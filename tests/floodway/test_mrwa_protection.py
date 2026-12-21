"""Regression tests for MRWA 2006 Table 5.1 rock slope protection."""

import pytest

from ryan_library.classes.floodway import FloodwayApplicabilityStatus
from ryan_library.functions.floodway import select_mrwa_rock_slope_protection
from ryan_library.functions.floodway.export import mrwa_rock_protection_record
from ryan_library.functions.floodway.mrwa_protection import review_mrwa_rock_slope_protection


@pytest.mark.parametrize(
    ("velocity", "rock_class", "thickness"),
    [
        (1.99, "None", None),
        (2.00, "Facing", 0.50),
        (2.59, "Facing", 0.50),
        (2.60, "Light", 0.75),
        (2.82, "Light", 0.75),
        (2.90, "1/4 tonne", 1.00),
        (3.51, "1/4 tonne", 1.00),
        (3.90, "1/2 tonne", 1.25),
        (4.50, "1 tonne", 1.60),
        (5.10, "2 tonne", 2.00),
        (5.70, "4 tonne", 2.50),
        (6.40, "4 tonne", 2.50),
    ],
)
def test_table_5_1_velocity_bands(
    velocity: float,
    rock_class: str,
    thickness: float | None,
) -> None:
    result = select_mrwa_rock_slope_protection(velocity)

    assert result.rock_class == rock_class
    assert result.section_thickness_m == thickness
    assert result.applicability is FloodwayApplicabilityStatus.LEGACY_REPRODUCTION


def test_table_5_1_above_source_range_requires_special_design() -> None:
    result = select_mrwa_rock_slope_protection(6.41)

    assert result.rock_class == "Special"
    assert result.section_thickness_m is None
    assert result.requires_special_design
    assert result.applicability is FloodwayApplicabilityStatus.SPECIALIST_REVIEW_REQUIRED


@pytest.mark.parametrize("edge", [2.0, 2.6, 2.9, 3.9, 4.5, 5.1, 5.7, 6.4])
def test_mrwa_edges(edge: float) -> None:
    before = review_mrwa_rock_slope_protection(edge - 1e-7)
    after = review_mrwa_rock_slope_protection(edge + 1e-7)
    assert before.upper_ms == edge
    assert after.lower_ms == edge
    assert before.upper_inclusive != after.lower_inclusive
    exact = select_mrwa_rock_slope_protection(edge)
    assert exact.rock_class == (before.result if before.upper_inclusive else after.result).rock_class


def test_table_5_1_export_distinguishes_upper_edge_from_special_design() -> None:
    edge = mrwa_rock_protection_record(select_mrwa_rock_slope_protection(6.4))
    special = mrwa_rock_protection_record(select_mrwa_rock_slope_protection(6.41))

    assert edge["rock_class"] == "4 tonne"
    assert edge["requires_special_design"] is False
    assert edge["velocity_band"] == {
        "lower_ms": 5.7,
        "upper_ms": 6.4,
        "lower_inclusive": True,
        "upper_inclusive": True,
    }
    assert special["rock_class"] == "Special"
    assert special["requires_special_design"] is True
    assert special["velocity_band"] == {
        "lower_ms": 6.4,
        "upper_ms": None,
        "lower_inclusive": False,
        "upper_inclusive": False,
    }
