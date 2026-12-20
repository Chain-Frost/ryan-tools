"""Reproduce cached workbook integration, not its defective rare-tail policy."""

import json
from pathlib import Path
from statistics import linear_regression
from typing import Any

import pytest

from ryan_library.functions.hydrology.aatoc import FrequencyDuration, annualise_closure

RECEIPT = Path(__file__).with_name("fixtures") / "aatoc_workbook_receipt.json"


def _cases() -> list[dict[str, Any]]:
    return json.loads(RECEIPT.read_text(encoding="utf-8"))["cases"]


@pytest.mark.parametrize("case", _cases(), ids=lambda case: case["id"])
def test_workbook_aep_trapezoids(case: dict[str, Any]) -> None:
    points = [
        FrequencyDuration(p / 100, hours, f"{case['sheet']}!A{row}:B{row}")
        for row, (p, hours) in enumerate(
            zip(case["aep_percent"], case["closure_hours"], strict=True), start=case["first"]
        )
    ]
    result = annualise_closure(
        points,
        basis="annual_maximum_aep",
        rare_tail_hours=None,
        frequent_zero_cutoff=None,
        method_provenance="Exact cached workbook inputs; no extra extrapolation",
    )
    assert result.integrated_hours_per_year == pytest.approx(case["total_hours_per_year"], rel=0, abs=1e-12)
    assert [part.hours_per_year for part in reversed(result.contributions)] == pytest.approx(
        case["contributions_hours_per_year"], rel=0, abs=1e-12
    )
    # Every worksheet stops at 1e-6 percent AEP, not zero probability.
    assert not result.rare_tail_covered
    assert result.frequent_tail_covered == (case["aep_percent"][0] == 100)
    assert not result.complete


@pytest.mark.parametrize("case", [case for case in _cases() if case["rare_formula"]], ids=lambda case: case["id"])
def test_forensic_reversed_excel_forecast(case: dict[str, Any]) -> None:
    # Excel FORECAST.LINEAR(x, known_y, known_x) used AEP as y and hours as x.
    # Reproduce the saved error only in this audit regression, never the solver.
    probabilities = case["aep_percent"]
    durations = case["closure_hours"]
    slope, intercept = linear_regression(durations[:-1], probabilities[:-1])
    cached_rare_hours = intercept + slope * probabilities[-1]
    assert cached_rare_hours == pytest.approx(durations[-1], rel=0, abs=1e-12)
