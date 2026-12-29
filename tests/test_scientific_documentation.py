"""Check selected scientific signatures without importing script launchers."""

from typing import cast

import pytest
from numpydoc.validate import validate  # pyright: ignore[reportMissingTypeStubs, reportUnknownVariableType]


@pytest.mark.parametrize(
    "target",
    [
        "pomm_statistics.find_aep_dur_mean",
        "pomm_statistics.compare_pomm_peaks",
        "flood_wave.analyse_wave",
        "flood_wave.review_loaded_po_wave",
        "flow_comparison.discharge_summary",
        "flow_comparison.compare_wave_reviews",
    ],
)
def test_scientific_contract(target: str) -> None:
    """Check missing, extra and misordered parameters and return descriptions."""
    errors = cast("list[tuple[str, str]]", validate(f"ryan_library.functions.tuflow.{target}")["errors"])
    failures = [(code, message) for code, message in errors if code in {"PR01", "PR02", "PR03", "RT03"}]
    assert not failures, failures
