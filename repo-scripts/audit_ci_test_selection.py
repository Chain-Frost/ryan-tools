"""Report file selection by the pytest invocations in .github/workflows/ci.yml.

This is a source audit of configured paths, including conditional steps. It
reports item filters without evaluating pytest collection, parameterisation,
platform skips, dependency probes, or runtime outcomes. No tests are imported.
"""

import argparse
import fnmatch
import re
import shlex
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

REPOSITORY = Path(__file__).absolute().parents[1]
WORKFLOW = Path(".github/workflows/ci.yml")
PYTEST_LINE = re.compile(r"^\s*(?:run: )?python -m pytest (?P<arguments>.+)$", re.MULTILINE)


@dataclass(frozen=True)
class Selection:
    """One potential pytest invocation, with the filters that limit it."""

    label: str
    runner: str
    paths: tuple[str, ...]
    ignores: tuple[str, ...]
    ignore_globs: tuple[str, ...]
    filters: tuple[str, ...]
    conditions: tuple[str, ...]
    doctests: tuple[str, ...]

    def selects(self, path: str) -> bool:
        """Check file selection independent of item filters."""
        return (
            any(_under(path, selector.split("::", 1)[0]) for selector in self.paths)
            and not any(_under(path, ignore) for ignore in self.ignores)
            and not any(fnmatch.fnmatchcase(path, pattern) for pattern in self.ignore_globs)
        )


def _under(path: str, directory: str) -> bool:
    return path == directory or path.startswith(directory + "/")


def _parse_selection(label: str, runner: str, arguments: list[str], conditions: tuple[str, ...]) -> Selection:
    parser = argparse.ArgumentParser(add_help=False, exit_on_error=False)
    parser.add_argument("paths", nargs="*")
    for option in ("--ignore", "--ignore-glob", "--deselect", "-m", "-k"):
        parser.add_argument(option, action="append", default=[])
    for option in ("-q", "-rs", "--require-test-data", "--doctest-modules"):
        parser.add_argument(option, action="store_true")
    for option in ("-W", "--durations", "--junitxml"):
        parser.add_argument(option)

    parsed, unknown = parser.parse_known_intermixed_args(arguments)
    paths: list[str] = parsed.paths
    # Direct library doctests are outside the test_*.py file population.
    doctests = tuple(
        path for path in paths if parsed.doctest_modules and _under(path, "ryan_library") and path.endswith(".py")
    )
    if (
        not paths
        or unknown
        or any(path not in doctests and not _under(path.split("::", 1)[0], "tests") for path in paths)
    ):
        msg = f"{label}: unsupported pytest selectors or options in {arguments!r}"
        raise ValueError(msg)
    marker_filters: list[str] = parsed.m
    keyword_filters: list[str] = parsed.k
    deselected: list[str] = parsed.deselect
    ignores: list[str] = parsed.ignore
    ignore_globs: list[str] = parsed.ignore_glob
    filters = tuple(
        f"{option} {value}"
        for option, values in (("-m", marker_filters), ("-k", keyword_filters), ("--deselect", deselected))
        for value in values
    )
    return Selection(label, runner, tuple(paths), tuple(ignores), tuple(ignore_globs), filters, conditions, doctests)


def _expand_selection(arguments: str, step: str) -> list[tuple[str, list[str], tuple[str, ...]]]:
    tokens = shlex.split(arguments)
    if "@selection" in tokens:
        # This one workflow defines a shared PowerShell array for the hosted split.
        domains = re.search(r"^\s*\$domains = @\(([^\n]+)\)$", step, re.MULTILINE)
        if domains is None or '@($domains | ForEach-Object { "--ignore=$_" })' not in step:
            msg = "Could not read hosted suite definition from the workflow"
            raise ValueError(msg)
        entries = shlex.split(domains[1].replace(",", " "))
        rest = [argument for argument in tokens if argument != "@selection"]
        return [
            (" / tuflow", entries + rest, ("matrix.suite == 'tuflow'",)),
            (" / general", ["tests", *(f"--ignore={path}" for path in entries), *rest], ("matrix.suite == 'general'",)),
        ]
    if "${checks[@]}" in tokens:
        # Include both the base Bash array and the optional installer appends.
        base = re.findall(r"^\s*checks=\(([^\n]+)\)$", step, re.MULTILINE)
        optional = re.findall(r"^\s*checks\+=\(([^\n]+)\)$", step, re.MULTILINE)
        if len(base) != 1:
            msg = "Could not read the fast-checks pytest array from the workflow"
            raise ValueError(msg)
        rest = [argument for argument in tokens if argument != "${checks[@]}"]
        return [
            ("", shlex.split(base[0]) + rest, ()),
            *(
                (" / optional installer checks", shlex.split(entry) + rest, ("installer-related scope",))
                for entry in optional
            ),
        ]
    return [("", tokens, ())]


def read_selections(source: str) -> list[Selection]:
    """Read the inline and block-style pytest commands used by CI."""
    selections: list[Selection] = []
    # This indentation and the two splats above deliberately follow ci.yml.
    for job in re.split(r"^  (?=[\w-]+:\s*$)", source.partition("\njobs:\n")[2], flags=re.MULTILINE):
        job_id = job.partition(":")[0]
        runner = re.search(r"^    runs-on: (.+)$", job, re.MULTILINE)
        job_condition = re.search(r"^    if: (.+)$", job, re.MULTILINE)
        for step in re.split(r"^      - ", job, flags=re.MULTILINE)[1:]:
            step_name = step.partition("\n")[0].removeprefix("name: ")
            step_condition = re.search(r"^        if: (.+)$", step, re.MULTILINE)
            conditions = tuple(match[1] for match in (job_condition, step_condition) if match is not None)
            joined = re.sub(r"[`\\]\r?\n\s+", " ", step)
            for command in PYTEST_LINE.finditer(joined):
                if runner is None:
                    msg = f"{job_id}: could not identify runner for {step_name}"
                    raise ValueError(msg)
                for suffix, arguments, extra in _expand_selection(command["arguments"], step):
                    selections.append(
                        _parse_selection(f"{job_id} / {step_name}{suffix}", runner[1], arguments, conditions + extra)
                    )
    if not selections:
        msg = "No supported pytest commands found in the workflow"
        raise ValueError(msg)
    return selections


def _test_files(root: Path) -> list[str]:
    result = subprocess.run(  # noqa: S603 - Pass the checkout path separately to a fixed Git query.
        # Resolve Git through the same PATH as the CI checkout.
        ["git", "-C", str(root), "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "tests"],  # noqa: S607
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    return sorted(
        {
            path
            for path in result.stdout.split("\0")
            if fnmatch.fnmatchcase(PurePosixPath(path).name, "test_*.py") and (root / path).is_file()
        }
    )


def report(root: Path) -> str:
    """Return a text audit of configured invocation coverage by test file."""
    selections = read_selections((root / WORKFLOW).read_text(encoding="utf-8"))
    files = _test_files(root)
    owners = {path: [selection for selection in selections if selection.selects(path)] for path in files}
    lines = [
        f"{WORKFLOW.as_posix()} pytest file selection ({len(files)} test files)",
        "Counts show potential file selection before item filters and runtime skips.",
        "Conditional steps are included. Python matrix versions are counted as one invocation per suite.",
        "",
    ]
    for selection in selections:
        count = sum(selection in lanes for lanes in owners.values())
        noun = "file" if count == 1 else "files"
        population = f"{count} {noun}"
        if selection.doctests:
            population = (f"{population} + " if count else "") + f"{len(selection.doctests)} library doctest modules"
        lines.append(f"{selection.label} [{selection.runner}] — {population}")
        lines.append(f"  Paths: {', '.join(selection.paths)}")
        if exclusions := selection.ignores + selection.ignore_globs:
            lines.append(f"  Exclusions: {', '.join(exclusions)}")
        if selection.filters:
            lines.append(f"  Item filters: {', '.join(selection.filters)}")
        for condition in selection.conditions:
            lines.append(f"  If: {condition}")
    for title, assigned in (("Unassigned files", False), ("Files selected by multiple invocations", True)):
        matching = {path: lanes for path, lanes in owners.items() if (len(lanes) > 1 if assigned else not lanes)}
        lines.append(f"\n{title} ({len(matching)})")
        for path, lanes in matching.items():
            suffix = " — " + "; ".join(lane.label for lane in lanes) if lanes else ""
            lines.append(f"  {path}{suffix}")
    return "\n".join(lines)


def main() -> int:
    """Run the read-only audit from a checkout."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repository", type=Path, nargs="?", default=REPOSITORY)
    args = parser.parse_args()
    try:
        print(report(args.repository))
    except (OSError, ValueError, argparse.ArgumentError, subprocess.CalledProcessError) as error:
        print(f"CI selection audit failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
