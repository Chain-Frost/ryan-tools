"""Protect consumer imports independently of the specialist calculation suites."""

from __future__ import annotations

import csv
import subprocess
import sys
from importlib import import_module
from pathlib import Path

ROOT = Path(__file__).absolute().parents[1]
MANIFEST = ROOT / "repo-scripts" / "migration" / "public-api.tsv"


def _check_forwarding() -> None:
    # These initializers keep their legacy package paths for nested imports.
    # Check every supported export without exposing new owner APIs implicitly.
    for consumer_path, owner_path in (
        ("ryan_library.processors.tuflow", "ryan_tuflow.processors.tuflow"),
        ("ryan_library.functions.culvert", "ryan_crossings.functions.culvert"),
    ):
        consumer = import_module(consumer_path)
        specialist = import_module(owner_path)
        assert set(consumer.__all__) <= set(specialist.__all__)
        for name in consumer.__all__:
            assert getattr(consumer, name) is getattr(specialist, name), name

    with MANIFEST.open(encoding="utf-8", newline="") as stream:
        entries = list(csv.DictReader(stream, delimiter="\t"))
    assert entries
    for entry in entries:
        legacy = import_module(entry["legacy_module"])
        owner = import_module(entry["target_module"])
        if entry["legacy_module"] == "ryan_library.functions.hydrology.catchment_characterisation":
            # This package retains a separate path for consumer submodules.
            for name in entry["typed_exports"].split(","):
                assert getattr(legacy, name) is getattr(owner, name), name
        else:
            assert legacy is owner, entry["legacy_module"]


def test_specialist_forwarding() -> None:
    # Isolate native library loading and registry initialisation from the rest of pytest.
    result = subprocess.run(
        [sys.executable, "-B", "-m", "tests.test_specialist_forwarding"],
        cwd=ROOT,
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


if __name__ == "__main__":
    _check_forwarding()
