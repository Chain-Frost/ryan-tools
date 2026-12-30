"""Report installed engineering dependencies and exercise the Ryan Tools installation routes."""

import argparse
import csv
import json
from collections import Counter
from importlib.metadata import PackageNotFoundError, distribution
from pathlib import Path

from check_candidate import PROBES, forwarded, verify_wheel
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


def main() -> None:
    """Check reader provenance and installed forwarding targets before reporting."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("route", choices=("pip", "repository"))
    route: str = parser.parse_args().route
    report = inventory()
    if route == "repository":
        requirement = (SCRIPTS / "pytuflow-requirement.txt").read_text(encoding="utf-8").strip()
        verify_wheel("pytuflow", SCRIPTS.parent / requirement)
    elif distribution("pytuflow").read_text("direct_url.json") is not None:
        msg = "Expected an index-resolved PyTUFLOW, found a direct installation"
        raise RuntimeError(msg)
    for owner, suffixes in PROBES.items():
        for suffix in suffixes:
            forwarded(owner, suffix)
    from ryan_library.functions.tuflow.pytuflow_compatibility import require_validation_api

    report["route"] = route
    report["reader"] = require_validation_api().diagnostic.message
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
