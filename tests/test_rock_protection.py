"""Tests for culvert outlet rock-protection selection."""

from csv import DictReader
from importlib.resources import files
from math import inf, nextafter

import pytest

from ryan_library.functions.hydrology.units import Quantity
from ryan_library.functions.rock_protection import (
    multi_pipe_outlet_rock_class,
    multi_pipe_outlet_rock_protection,
    review_multi_pipe_outlet,
)


@pytest.mark.parametrize(
    ("diameter_m", "velocity_m_per_s", "expected_class"),
    [
        (1.5, 2.61, "Facing"),  # Workbook X3.
        (1.8, 3.41, "1/4 Tonne"),  # Workbook X4.
        (2.1, 3.67, "1/4 Tonne"),  # Workbook X11.
        (2.4, 3.90, "1/2 Tonne"),  # Workbook X12.
    ],
)
def test_multi_pipe_outlet_rock_class_matches_workbook_examples(
    diameter_m: float,
    velocity_m_per_s: float,
    expected_class: str,
) -> None:
    assert multi_pipe_outlet_rock_class(diameter_m, velocity_m_per_s) == expected_class


def test_velocity_band_upper_bound_is_inclusive() -> None:
    assert multi_pipe_outlet_rock_class(0.9, 1.3) == "Facing"
    assert multi_pipe_outlet_rock_class(0.9, 1.300_001) == "Facing"
    assert multi_pipe_outlet_rock_protection(0.9, 2.9).nominal_d50_mm == 200
    assert multi_pipe_outlet_rock_protection(0.9, 2.900_001).nominal_d50_mm == 300


def test_recommendation_includes_related_workbook_values() -> None:
    recommendation = multi_pipe_outlet_rock_protection(2.4, 3.9)

    assert recommendation.rock_class == "1/2 Tonne"
    assert recommendation.nominal_d50_mm == 600
    assert recommendation.rock_thickness_m == 1.25
    assert recommendation.rounded_rock_d50_mm == 700
    assert recommendation.rock_d50_mm == 700
    assert recommendation.apron_length_diameters == 5


def test_corrected_1_2_m_high_velocity_band_is_available() -> None:
    assert multi_pipe_outlet_rock_class(1.2, 4.8) == "1/2 Tonne"


@pytest.mark.parametrize(
    ("diameter_m", "velocity_m_per_s"),
    [(1.0, 2.0), (0.9, 0.0), (0.9, 5.0), (float("nan"), 2.0), (1.5, float("inf"))],
)
def test_unavailable_or_non_finite_inputs_raise(diameter_m: float, velocity_m_per_s: float) -> None:
    with pytest.raises(ValueError):
        multi_pipe_outlet_rock_class(diameter_m, velocity_m_per_s)


def test_outlet_evidence() -> None:
    selected = review_multi_pipe_outlet(1.2, 4.9, pipe_count=2)
    assert selected.result == multi_pipe_outlet_rock_protection(1.2, 4.9)
    assert selected.pipe_count == 2
    assert selected.source_note is not None
    assert selected.velocity_lower_exclusive_m_per_s == 4.5
    assert selected.velocity_upper_inclusive_m_per_s == 4.9
    assert "Figure 3.17" in selected.source
    with pytest.raises(ValueError, match="at least two"):
        review_multi_pipe_outlet(1.2, 4.9, pipe_count=1)


def test_declared_units_preserve_band_and_provenance() -> None:
    diameter = Quantity(900, "mm")
    velocity = Quantity(10.44, "km/h")
    selected = review_multi_pipe_outlet(diameter, velocity, pipe_count=2)
    canonical = review_multi_pipe_outlet(0.9, 2.9, pipe_count=2)
    assert selected.result == canonical.result
    assert selected.culvert_diameter_m == canonical.culvert_diameter_m
    assert selected.outlet_velocity_m_per_s == canonical.outlet_velocity_m_per_s
    assert selected.supplied_diameter is diameter
    assert selected.supplied_velocity is velocity
    assert selected.result.nominal_d50_mm == 200


def test_incompatible_declared_outlet_units() -> None:
    with pytest.raises(ValueError, match="Incompatible units"):
        review_multi_pipe_outlet(Quantity(0.9, "m²"), 2.9, pipe_count=2)
    with pytest.raises(ValueError, match="Incompatible units"):
        review_multi_pipe_outlet(0.9, Quantity(2.9, "m³/s"), pipe_count=2)


@pytest.mark.parametrize("diameter", [0.9, 1.2, 1.5, 1.8, 2.1, 2.4, 2.7])
def test_transcribed_outlet_transitions(diameter: float) -> None:
    table = files("ryan_library.functions").joinpath("data", "agrd05b_figure_3_17.csv")
    with table.open(encoding="utf-8-sig") as source:
        limits = [
            float(row["velocity_upper_inclusive_m_per_s"])
            for row in DictReader(source)
            if float(row["culvert_diameter_m"]) == diameter
        ]
    assert len(limits) == 6
    # Regression against the workbook transcription. No tolerance at a discrete band edge.
    lower = 0.0
    for rank, upper in enumerate(limits, start=1):
        for speed in (nextafter(lower, inf), nextafter(upper, 0.0), upper):
            band = review_multi_pipe_outlet(diameter, speed, pipe_count=2)
            assert band.velocity_lower_exclusive_m_per_s == lower
            assert band.velocity_upper_inclusive_m_per_s == upper
            assert band.result.nominal_d50_mm == rank * 100
            assert band.result.apron_length_diameters == 3 + (rank - 1) // 2
            assert band.result.rounded_rock_d50_mm == (300, 300, 300, 400, 500, 700)[rank - 1]
            assert (band.source_note is not None) == (diameter == 1.2 and rank == 6)
        lower = upper
    with pytest.raises(ValueError, match="No outlet rock-protection band"):
        review_multi_pipe_outlet(diameter, nextafter(lower, inf), pipe_count=2)


@pytest.mark.parametrize("diameter_m", [0.9, 1.2, 1.5])
def test_workbook_class_step_at_disputed_velocity(diameter_m: float) -> None:
    # Fixed workbook regression for #631. Deriving the edge from the CSV would hide a moved threshold.
    at_edge = review_multi_pipe_outlet(diameter_m, 4.5, pipe_count=2).result
    above = review_multi_pipe_outlet(diameter_m, nextafter(4.5, inf), pipe_count=2).result

    assert at_edge.nominal_d50_mm == 500
    assert at_edge.rock_class == "1/4 Tonne"
    assert at_edge.rock_d50_mm == 550
    assert at_edge.rock_thickness_m == 1.0
    assert above.nominal_d50_mm == 600
    assert above.rock_class == "1/2 Tonne"
    assert above.rock_d50_mm == 700
    assert above.rock_thickness_m == 1.25
    assert at_edge.apron_length_diameters == above.apron_length_diameters == 5
