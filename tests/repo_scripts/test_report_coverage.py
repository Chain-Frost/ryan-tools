"""Keep coverage populations distinct and enforce exact consumer thresholds."""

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


def test_consumer_floors(monkeypatch: pytest.MonkeyPatch) -> None:
    """Reject empty data and regressions hidden by one-decimal rounding."""
    monkeypatch.setattr(sys, "path", [str(Path(__file__).absolute().parents[2] / "repo-scripts/migration"), *sys.path])
    report = importlib.import_module("report_coverage")
    counts = {"num_statements": 10000, "covered_lines": 8000, "num_branches": 10000, "covered_branches": 7400}
    report.check_consumer(counts)
    for field, label in (("covered_lines", "statements"), ("covered_branches", "branches")):
        with pytest.raises(SystemExit, match=label):
            report.check_consumer({**counts, field: counts[field] - 1})
    with pytest.raises(SystemExit, match="branches"):
        report.check_consumer({**counts, "num_branches": 0, "covered_branches": 0})
