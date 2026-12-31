"""Report installed engineering dependencies and exercise the Ryan Tools installation routes."""

import argparse
import csv
import json
import subprocess
import sys
from collections import Counter
from contextlib import redirect_stdout
from importlib import import_module
from importlib.metadata import PackageNotFoundError, distribution
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory

from check_candidate import PROBES, check_consumer, forwarded, verify_wheel
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

SCRIPTS = Path(__file__).absolute().parents[1]
REQUIRED = frozenset({"ryan-tools", *PROBES, "ryan-culverts", "run-hy8", "pyrorb", "pytuflow"})
OPTIONAL = frozenset({"pmp-toolkit", "ffa-toolkit", "pyromb"})


def ownership(path: Path) -> Counter[str]:
    """Count unique forwarded paths and reject an owner without a consumer probe."""
    counts: Counter[str] = Counter()
    seen: set[str] = set()
    with path.open(encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream, delimiter="\t"):
            legacy = row["legacy_path"]
            if legacy in seen:
                msg = f"Duplicate legacy path: {legacy}"
                raise ValueError(msg)
            seen.add(legacy)
            counts[row["target_module"].split(".")[0].replace("_", "-")] += 1
    if counts.keys() != PROBES.keys():
        msg = f"Unmatched compatibility owners and probes: {sorted(counts.keys() ^ PROBES.keys())}"
        raise ValueError(msg)
    return counts


def engineering_requirements(requirements: list[str]) -> list[str]:
    """Retain extras and markers without claiming optional dependencies were activated."""
    parsed = (Requirement(raw) for raw in requirements)
    return sorted(str(req) for req in parsed if canonicalize_name(req.name) in REQUIRED | OPTIONAL)


def inventory() -> dict[str, object]:
    """Read installed wheel metadata separately from the checkout's compatibility map."""
    counts = ownership(SCRIPTS / "migration" / "compatibility-map.tsv")
    packages: dict[str, object] = {}
    for name in sorted(REQUIRED | OPTIONAL):
        try:
            installed = distribution(name)
        except PackageNotFoundError:
            if name in REQUIRED:
                raise
            packages[name] = None
            continue
        packages[name] = {
            "version": installed.version,
            "engineering_requirements": engineering_requirements(installed.requires or []),
        }
    return {"forwarders_by_owner": dict(counts), "distributions": packages}


def _run_preflight(root: Path, report: Path) -> tuple[int, list[tuple[str, str, str, str]]]:
    """Exercise the installed runner without launching a solver or exporting commands."""
    command = [
        sys.executable,
        "-I",
        "-m",
        "model_management.run_tuflow_simulations",
        "--mode",
        "textfiles",
        "--input-file",
        str(root / "runs.txt"),
        "--no-tcf",
        "--preflight-only",
        "--preflight-report",
        str(report),
        "--no-export",
        "--no-pause",
    ]
    # Keep all child output away from the inventory's JSON stream.
    # Use this interpreter, the fixed runner module and synthetic preflight inputs.
    result = subprocess.run(command, cwd=root, stdout=sys.stderr, check=False, timeout=90)  # noqa: S603
    with report.open(encoding="utf-8-sig", newline="") as stream:
        errors = [
            (row["run_index"], row["flags"], row["kind"], Path(row["path"]).name)
            for row in csv.DictReader(stream)
            if row["severity"] == "error"
        ]
    return result.returncode, errors


def check_batch_validation() -> dict[str, object]:
    """Require one valid plan and a single correctly attributed header failure on replay."""
    with TemporaryDirectory() as directory:
        root = Path(directory)
        (root / "model.tcf").write_text("BC Database == bc_<<~s1~>>.csv\n", encoding="utf-8")
        (root / "runs.txt").write_text("-s1 DEV model.tcf\n-s1 EXG model.tcf\n", encoding="utf-8")
        for scenario in ("DEV", "EXG"):
            (root / f"bc_{scenario}.csv").write_text(
                f"Name,Source,Column 1,Column 2\nflow,{scenario}.csv,Time,Flow\n", encoding="utf-8"
            )
            (root / f"{scenario}.csv").write_text("Time,Flow\n0,10\n1,20\n", encoding="utf-8")
        valid = _run_preflight(root, root / "valid.csv")
        (root / "EXG.csv").write_text("Time,Other\n0,10\n1,20\n", encoding="utf-8")
        invalid = _run_preflight(root, root / "invalid.csv")
    if valid != (0, []) or invalid != (1, [("2", "-s1 EXG", "csv_header", "EXG.csv")]):
        msg = f"Unexpected installed preflight results: {valid=}, {invalid=}"
        raise RuntimeError(msg)
    return {"valid_exit": valid[0], "invalid_exit": invalid[0], "errors": invalid[1]}


def check_discovery() -> dict[str, int]:
    """Read published contracts outside the checkout without executing provider-supplied text."""
    catalogue = import_module("ryan_library.capabilities")
    server = import_module("ryan_library.mcp.server")
    if server.mcp is None or server.check_repo_health()["repository_root"] is not None:
        msg = "Expected an installed MCP server outside a checkout"
        raise RuntimeError(msg)
    inventory = catalogue.list_packages()
    counts = {item["package"]: item["count"] for item in inventory["packages"] if item["count"]}
    missing = (REQUIRED | {"pmp-toolkit", "ffa-toolkit"}) - {"pytuflow"} - counts.keys()
    if missing or inventory["warnings"]:
        msg = f"Missing catalogues {sorted(missing)} or invalid metadata {inventory['warnings']}"
        raise RuntimeError(msg)
    for key in ("frequency.compare_regional", "rainfall.check_storm_export", "gsdm.calculate_manual"):
        recipe = catalogue.get_example(key)
        if not recipe.get("example") or recipe["missing_packages"] or recipe["version_warnings"]:
            msg = f"Unavailable installed example {key}"
            raise RuntimeError(msg)
    return counts


def check_installation(route: str) -> dict[str, object]:
    """Exercise the installed packages and record reader capabilities."""
    report = inventory()
    if route == "repository":
        requirement = (SCRIPTS / "pytuflow-requirement.txt").read_text(encoding="utf-8").strip()
        verify_wheel("pytuflow", SCRIPTS.parent / requirement)
    elif distribution("pytuflow").read_text("direct_url.json") is not None:
        msg = "Expected an index-resolved PyTUFLOW, found a direct installation"
        raise RuntimeError(msg)
    for owner in sorted(PROBES):
        check_consumer(owner)
    reader = import_module("pytuflow")
    with TemporaryDirectory() as directory:
        control = Path(directory) / "synthetic.tcf"
        control.write_text("Start Time == 0\nEnd Time == 1\n", encoding="utf-8")
        if reader.TCF(control).context({}) is None:
            msg = "No model context from the installed TCF reader"
            raise RuntimeError(msg)
    compatibility = forwarded("ryan-tuflow", "functions.tuflow.pytuflow_compatibility")
    if route == "repository" or find_spec("pytuflow.batch_validation") is not None:
        status = compatibility.require_validation_api().diagnostic
    else:
        status = compatibility.check_validation_capabilities()
    report["preflight"] = check_batch_validation() if status.available else None
    if route == "pip":
        report["discovery"] = check_discovery()
    report["route"] = route
    report["batch_validation"] = {"available": status.available, "diagnostic": status.message}
    return report


def main() -> None:
    """Check reader provenance and installed forwarding targets before reporting."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("route", choices=("pip", "repository"))
    route: str = parser.parse_args().route
    # Some reader versions bind their log handler to stdout at import time.
    with redirect_stdout(sys.stderr):
        report = check_installation(route)
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
