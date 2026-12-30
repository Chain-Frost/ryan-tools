"""Report installed engineering dependencies and exercise the Ryan Tools installation routes."""

import argparse
import csv
import json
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
