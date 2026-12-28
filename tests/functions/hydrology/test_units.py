"""Explicit unit conversions and published-equation input contracts."""

import json
from dataclasses import replace
from math import nextafter
from typing import cast

import pytest

from ryan_library.functions.hydrology import kimberley_screening as kimberley
from ryan_library.functions.hydrology import wheatbelt_screening as wheatbelt
from ryan_library.functions.hydrology.arr1987 import screening as arr1987
from ryan_library.functions.hydrology.arr1987.equations import index_flood
from ryan_library.functions.hydrology.arr1987.rainfall import rainfall_requests
from ryan_library.functions.hydrology.flavell import kimberley as kimberley_flow
from ryan_library.functions.hydrology.flavell import wheatbelt as wheatbelt_flow
from ryan_library.functions.hydrology.units import Quantity, convert_value
from tests.functions.hydrology.regional_benchmarks.test_inputs import PRM, scenario
from tests.functions.hydrology.test_kimberley_screening import example as kimberley_example
from tests.functions.hydrology.test_wheatbelt_screening import example as wheatbelt_example


@pytest.mark.parametrize(
    ("value", "source", "target", "expected"),
    [
        (10_000, "m2", "ha", 1),
        (10_000, "ha", "km²", 100),
        (20_000, "m", "km", 20),
        (1, "%", "m/km", 10),
        (0.003, "m/m", "m/km", 3),
        (0.75, "fraction", "%", 75),
        (30, "cm/yr", "mm/year", 300),
        (15.2, "cm", "mm", 152),
        (90, "min", "h", 1.5),
        (1.5, "mm/min", "mm/h", 90),
        (36, "km/h", "m/s", 10),
        (1250, "L/s", "m³/s", 1.25),
        (0.3, "%", "m/km", 3),
        (0.3, "m/year", "mm/year", 300),
        (1, "km**2", "m2", 1_000_000),
        (1, "square kilometre", "ha", 100),
    ],
)
def test_convert_value(value: float, source: str, target: str, expected: float) -> None:
    assert convert_value(value, source, target) == expected


@pytest.mark.parametrize("value", [True, "1", float("nan"), float("inf"), 10**1_000])
def test_invalid_magnitude(value: object) -> None:
    with pytest.raises(ValueError, match="finite"):
        convert_value(cast("float", value), "m", "km")


@pytest.mark.parametrize(
    ("source", "target"),
    [
        ("unknown", "unknown"),
        ("km", "km²"),
        ("mm/year", "mm"),
        ("mm/year", "mm/h"),
        ("mm/h", "m/s"),
        ("m/year", "m/s"),
        ("degree", "m/km"),
        ("2 km²", "km²"),
        ("m*s/s", "m"),
    ],
)
def test_incompatible_or_unknown_units(source: str, target: str) -> None:
    with pytest.raises(ValueError, match=r"Unknown unit|Incompatible units"):
        convert_value(1, source, target)


def test_bad_labels_and_conversion_overflow() -> None:
    with pytest.raises(ValueError, match="explicit text"):
        convert_value(1, cast("str", []), "m")
    assert Quantity(1, cast("str", [])).value_in("m") is None
    with pytest.raises(ValueError, match="out of range"):
        convert_value(1e308, "km", "mm")
    with pytest.raises(ValueError, match="out of range"):
        convert_value(5e-324, "mm", "km")


def test_quantity_reexports_and_conversion_provenance() -> None:
    assert arr1987.Quantity is kimberley.Quantity is wheatbelt.Quantity is Quantity
    original = Quantity(1, "ha")
    converted = original.to("m²").to("km²")
    assert converted.value_in("km²") == 0.01
    assert converted.value_in("km2") == 0.01
    assert converted.value_in("ha") is None
    assert converted.supplied is original
    assert converted.to("km²") is converted


def test_arr1987_request_and_index_flood_use_calculation_units() -> None:
    method = "ARR1987_PILBARA_IFM"
    canonical = scenario(method)
    raw_area = Quantity(10_000, "ha")
    raw = {**canonical.quantities, "area_km2": raw_area}
    assert arr1987.screen(replace(canonical, quantities=raw), method, 5).status == "INVALID_INPUT"
    converted = {
        **raw,
        "area_km2": raw_area.to("km²"),
        "mainstream_length_km": Quantity(20_000, "m").to("km"),
        "eas_m_per_km": Quantity(0.3, "%").to("m/km"),
        "mar_mm": Quantity(30, "cm/year").to("mm/year"),
    }
    result = arr1987.screen(replace(canonical, quantities=converted), method, 5)
    assert result.effective_values == arr1987.screen(canonical, method, 5).effective_values
    assert result.review.quantities["area_km2"].supplied is raw_area
    assert (
        index_flood(replace(canonical, quantities=converted), method, 5).flow_m3s
        == index_flood(canonical, method, 5).flow_m3s
    )
    prm = scenario(PRM)
    assert rainfall_requests(replace(prm, quantities=converted), PRM) == rainfall_requests(prm, PRM)


def test_kimberley_preserves_converted_depth_evidence() -> None:
    canonical = kimberley_example()
    assert canonical.rainfall is not None
    supplied = Quantity(23, "cm")
    unconverted = replace(canonical, rainfall=replace(canonical.rainfall, depth=supplied))
    assert any(f.status == "INVALID_INPUT" for f in kimberley.screen(unconverted, kimberley.AREA, 20).findings)
    converted = replace(canonical, rainfall=replace(canonical.rainfall, depth=supplied.to("mm")))
    record = kimberley.screen(converted, kimberley.AREA, 20)
    assert dict(record.diagnostics)["declared_rainfall_depth_mm"] == 230
    depth = json.loads(record.input_snapshot_json)["rainfall"]["depth"]
    assert depth == {"value": 23, "unit": "cm", "effective": {"value": 230, "unit": "mm"}}
    assert (
        kimberley_flow(converted, kimberley.AREA, 20).flow_m3s == kimberley_flow(canonical, kimberley.AREA, 20).flow_m3s
    )


def test_wheatbelt_mixed_source_units_use_effective_rainfall_depths() -> None:
    canonical = wheatbelt_example()
    source_depth = Quantity(10, "cm")
    converted = replace(
        canonical,
        clearing=(Quantity(0.8, "fraction").to("%"), Quantity(20, "%"), Quantity(0, "%")),
        rainfall=(*canonical.rainfall[:2], replace(canonical.rainfall[2], depth=source_depth.to("mm"))),
    )
    result = wheatbelt.screen(converted, wheatbelt.METHOD, 20)
    baseline = wheatbelt.screen(canonical, wheatbelt.METHOD, 20)
    assert result.findings == baseline.findings
    assert result.diagnostics == baseline.diagnostics
    depth = json.loads(result.input_snapshot_json)["rainfall"][2]["depth"]
    assert depth == {"value": 10, "unit": "cm", "effective": {"value": 100, "unit": "mm"}}
    assert wheatbelt_flow(converted, 20).flow_m3s == wheatbelt_flow(canonical, 20).flow_m3s


@pytest.mark.parametrize(
    ("supplied", "expected"),
    [
        ("km2", "km²"),
        ("km^2", "km²"),
        ("km**2", "km²"),
        ("square kilometre", "km²"),
        ("square kilometer", "km²"),
        ("mm/yr", "mm/year"),
        ("millimetre", "mm"),
        ("hr", "h"),
        ("percent", "%"),
        ("degree", "deg"),
        ("m**3/s", "m³/s"),
        ("litre/second", "L/s"),
    ],
)
def test_equivalent_spellings(supplied: str, expected: str) -> None:
    quantity = Quantity(7.25, supplied)
    assert quantity.matches_unit(expected)
    assert quantity.value_in(expected) == 7.25
    converted = quantity.to(expected)
    assert converted.supplied is quantity
    assert converted.value == 7.25


def test_conversion_respects_exact_slope_limit() -> None:
    assert convert_value(nextafter(0.3, 0), "%", "m/km") < 3
    assert convert_value(0.3, "%", "m/km") == 3
    assert convert_value(nextafter(0.3, 1), "%", "m/km") > 3
    assert not Quantity(0.3, "%").matches_unit("m/km")
    assert not Quantity(100, "ha").matches_unit("km²")
    assert not Quantity(1, "unknown").matches_unit("unknown")
