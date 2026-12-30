"""Report consumer, forwarding and script coverage separately from a single branch run."""

import argparse
import json
import subprocess
from pathlib import Path
from typing import TypedDict

from generate_compatibility import TOOL_DIRECTORY, read_mappings


class Counts(TypedDict):
    """Statement and branch counts from a coverage.py JSON summary."""

    num_statements: int
    covered_lines: int
    num_branches: int
    covered_branches: int


def source_groups(paths: set[Path], forwarded: set[Path]) -> dict[str, set[Path]]:
    """Partition tracked sources, including scripts never imported during collection."""
    library = {path for path in paths if path.parts[0] == "ryan_library"}
    scripts = {path for path in paths if path.parts[0] == "ryan-scripts"}
    if not forwarded or not forwarded <= library or not library - forwarded or not scripts:
        msg = "Expected tracked library, mapped forwarders and scripts. Check the checkout and compatibility map."
        raise ValueError(msg)
    return {"Consumer": library - forwarded, "Forwarding": forwarded, "Scripts": scripts}


def fraction(covered: int, total: int) -> str:
    """Show the denominator, distinguishing an empty population from full coverage."""
    return f"{covered}/{total} ({covered / total:.1%})" if total else "n/a"


def check_consumer(counts: Counts) -> None:
    """Apply separate floors to exact counts before display rounding."""
    for label, hits, total, minimum in (
        ("statements", counts["covered_lines"], counts["num_statements"], 80),
        ("branches", counts["covered_branches"], counts["num_branches"], 74),
    ):
        if not total or hits * 100 < total * minimum:
            msg = f"Consumer {label}: {hits}/{total} fails the {minimum}% minimum."
            raise SystemExit(msg)


def main() -> None:
    """Build per-file reports with explicit tracked paths and print a Markdown summary."""
    from coverage import Coverage

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Enforce consumer statement and branch floors")
    args = parser.parse_args()
    listing = subprocess.check_output(
        ["git", "ls-files", "-z", "--", "ryan_library/*.py", "ryan-scripts/*.py"],  # noqa: S607 - Use checkout Git.
    )
    paths = {Path(name) for name in listing.decode().split("\x00") if name}
    forwarded = {entry.legacy for entry in read_mappings(TOOL_DIRECTORY / "compatibility-map.tsv")}
    groups = source_groups(paths, forwarded)
    data = Coverage()
    data.load()
    if not data.get_data().has_arcs():
        msg = "Missing branch data. Run coverage with --branch before reporting."
        raise ValueError(msg)

    output = Path("htmlcov")
    output.mkdir(exist_ok=True)
    print("| Source | Files | Statements | Branches |")
    print("| --- | ---: | ---: | ---: |")
    summaries: dict[str, Counts] = {}
    for name, sources in groups.items():
        report = output / f"{name.lower()}.json"
        data.json_report(morfs=sorted(map(str, sources)), outfile=str(report))
        summary: Counts = json.loads(report.read_text(encoding="utf-8"))["totals"]
        summaries[name] = summary
        lines = fraction(summary["covered_lines"], summary["num_statements"])
        branches = fraction(summary["covered_branches"], summary["num_branches"])
        print(f"| {name} | {len(sources)} | {lines} | {branches} |")
    if args.check:
        check_consumer(summaries["Consumer"])


if __name__ == "__main__":
    main()
