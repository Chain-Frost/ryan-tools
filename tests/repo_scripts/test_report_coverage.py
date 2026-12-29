"""Keep coverage populations distinct without installing coverage in hosted test jobs."""

import importlib
import sys
from pathlib import Path

import pytest


def test_coverage_populations(monkeypatch: pytest.MonkeyPatch) -> None:
    """Include unexecuted wrappers and separate every mapped forwarder from consumer code."""
    monkeypatch.setattr(sys, "path", [str(Path(__file__).absolute().parents[2] / "repo-scripts/migration"), *sys.path])
    report = importlib.import_module("report_coverage")
    consumer = Path("ryan_library/orchestrators/example.py")
    forwarding = Path("ryan_library/functions/legacy.py")
    script = Path("ryan-scripts/standalone/example.py")
    sources = {consumer, forwarding, script}
    assert report.source_groups(sources, {forwarding}) == {
        "Consumer": {consumer},
        "Forwarding": {forwarding},
        "Scripts": {script},
    }
    with pytest.raises(ValueError, match="compatibility map"):
        report.source_groups(sources - {forwarding}, {forwarding})
    assert report.fraction(0, 0) == "n/a"
    assert report.fraction(1, 4) == "1/4 (25.0%)"
