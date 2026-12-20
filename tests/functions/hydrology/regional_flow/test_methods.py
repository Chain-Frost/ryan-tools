"""Source arithmetic, probability and suitability regression tests."""

import csv
from pathlib import Path

import pytest

from ryan_library.functions.hydrology.regional_flow.methods import (
    AREAS,
    ARIS,
    METHODS,
    Catchment,
    InputError,
    Method,
    calculate,
    frequency_factor,
    partial_series_aep_percent,
)
from ryan_library.orchestrators.hydrology.regional_flow_workflow import read_catchments

FIXTURES = Path(__file__).parents[3] / "fixtures" / "regional-flow"


def fixture_catchment(key: str = "NODE", **overrides: str) -> Catchment:
    original = next(c for c in read_catchments(FIXTURES / "synthetic_catchments.csv") if c.identifier == key)
    return Catchment({**original.values, **overrides})


def test_independent_benchmarks() -> None:
    with (FIXTURES / "benchmarks.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            assert row["method"] in METHODS
            method: Method = METHODS[0] if row["method"] == METHODS[0] else METHODS[1]
            result = calculate(fixture_catchment(row["catchment_id"]), method)
            assert result.status == "CALCULATED_REVIEW", result.warnings
            assert list(result.flows) == list(ARIS)
            for ari in ARIS:
                assert result.flows[ari] == pytest.approx(float(row[f"q{ari}_m3s"]), rel=1e-10, abs=1e-7)


def test_both_q20_branches() -> None:
    assert calculate(fixture_catchment(), METHODS[0]).trace["q20_selected_equation"] == 5
    assert calculate(fixture_catchment("DIRECT"), METHODS[0]).trace["q20_selected_equation"] == 4


def test_shape_inversion_not_silent() -> None:
    inverse = fixture_catchment(mainstream_length_km="20")
    assert calculate(inverse, METHODS[0]).status == "OUTSIDE_SAMPLE"
    result = calculate(inverse, METHODS[0], allow_extrapolation=True)
    assert result.status == "EXTRAPOLATED_REVIEW"
    assert result.trace["shape_effective"] == 2.5
    assert result.flows == calculate(fixture_catchment(), METHODS[0]).flows
    assert any(w.startswith("SHAPE_INVERTED") for w in result.warnings)


@pytest.mark.parametrize("method", METHODS)
def test_table_bounds_and_known_middle_node(method: Method) -> None:
    m = method
    expected_50 = (
        (1.66, 1.72, 1.78, 1.83, 1.88, 1.93, 2.00) if m == METHODS[0] else (1.69, 1.70, 1.72, 1.73, 1.74, 1.75, 1.77)
    )
    expected_100 = (
        (2.44, 2.61, 2.75, 2.87, 3.03, 3.20, 3.42) if m == METHODS[0] else (2.54, 2.58, 2.62, 2.65, 2.69, 2.73, 2.76)
    )
    for area, f50, f100 in zip(AREAS, expected_50, expected_100, strict=True):
        assert frequency_factor(m, 50, area)[0] == f50
        assert frequency_factor(m, 100, area)[0] == f100
    for outside in (0.01, 100001, float("nan"), 0):
        with pytest.raises(InputError, match="outside published"):
            frequency_factor(m, 50, outside)


@pytest.mark.parametrize(
    ("overrides", "status"),
    [
        ({"area_km2": "0"}, "INVALID_INPUT"),
        ({"area_km2": "NaN"}, "INVALID_INPUT"),
        ({"eas_m_per_km": "-1"}, "INVALID_INPUT"),
        ({"eas_m_per_km": ""}, "MISSING_INPUT"),
        ({"centroid_lat_deg": "22.5"}, "INVALID_INPUT"),
        ({"centroid_lon_deg": "785100"}, "INVALID_INPUT"),
        ({"coordinate_crs": "EPSG:7851"}, "INVALID_INPUT"),
        ({"slope_method": "endpoint"}, "UNSUITABLE_SLOPE"),
        ({"region": "other"}, "UNSUITABLE_REGION"),
        ({"region_evidence": ""}, "MISSING_INPUT"),
        ({"geometry_source": ""}, "MISSING_INPUT"),
        ({"area_km2": "1e308", "eas_m_per_km": "1e308"}, "INVALID_INPUT"),
    ],
)
def test_invalid_inputs_cannot_be_overridden(overrides: dict[str, str], status: str) -> None:
    for method in METHODS:
        run = calculate(fixture_catchment(**overrides), method, allow_extrapolation=True)
        assert run.status == status
        assert not run.flows


def test_2006_does_not_require_length_or_rainfall() -> None:
    c = fixture_catchment("MISSING_LENGTH")
    assert calculate(c, METHODS[0]).status == "MISSING_INPUT"
    result = calculate(c, METHODS[1])
    assert result.status == "CALCULATED_REVIEW"
    assert len(result.flows) == 6
    assert any(w.startswith("SUPPLEMENTARY_INPUT_MISSING") for w in result.warnings)


def test_sample_and_table_limits_distinct() -> None:
    c = fixture_catchment("SMALL")
    for method in METHODS:
        assert calculate(c, method).status == "OUTSIDE_SAMPLE"
        assert calculate(c, method, allow_extrapolation=True).status == "EXTRAPOLATED_REVIEW"
    c = fixture_catchment(area_km2="0.05", mainstream_length_km="0.4")
    result = calculate(c, METHODS[0], allow_extrapolation=True)
    assert set(result.flows) == {2, 5, 10, 20}
    assert set(result.blocked) == {50, 100}


def test_partial_series_probability_not_nominal() -> None:
    assert partial_series_aep_percent(2) == pytest.approx(39.3469340287, abs=1e-9)
    assert partial_series_aep_percent(100) == pytest.approx(0.9950166251, abs=1e-9)


def test_2006_optional_malformed_length_does_not_block() -> None:
    c = fixture_catchment(mainstream_length_km="bad")
    assert calculate(c, METHODS[0]).status == "INVALID_INPUT"
    assert calculate(c, METHODS[1]).status == "CALCULATED_REVIEW"


def test_outside_rainfall_sample_warns_and_blocks_by_default() -> None:
    c = fixture_catchment(mar_mm="600")
    result = calculate(c, METHODS[0])
    assert result.status == "OUTSIDE_SAMPLE"
    assert any("mar_mm" in w for w in result.warnings)
    assert not result.flows


@pytest.mark.parametrize("field", ["geometry_source", "slope_source"])
@pytest.mark.parametrize("allow_extrapolation", [False, True])
def test_engineering_hold_precedes_calculation(field: str, allow_extrapolation: bool) -> None:
    c = fixture_catchment(**{field: "ENGINEERING HOLD; unresolved profile review"})
    for method in METHODS:
        result = calculate(c, method, allow_extrapolation=allow_extrapolation)
        assert result.status == "MISSING_INPUT"
        assert "unresolved profile review" in result.reason
        assert not result.flows
        assert not result.trace


@pytest.mark.parametrize(
    ("method", "ari", "expected"),
    [
        (METHODS[0], 50, (1.83 * 1.88) ** 0.5),
        (METHODS[0], 100, (2.87 * 3.03) ** 0.5),
        (METHODS[1], 50, (1.73 * 1.74) ** 0.5),
        (METHODS[1], 100, (2.65 * 2.69) ** 0.5),
    ],
)
def test_independent_log_midpoint(method: Method, ari: int, expected: float) -> None:
    # At the geometric midpoint of the published 100 and 1000 km² nodes,
    # log-log interpolation gives the geometric mean of their literal factors.
    factor, evidence = frequency_factor(method, ari, (100.0 * 1000.0) ** 0.5)
    assert factor == pytest.approx(expected, rel=1e-12)
    assert evidence["weight"] == pytest.approx(0.5, abs=1e-12)
