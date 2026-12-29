"""Check that regional calculations preserve the units supplied by the caller."""

import json
from dataclasses import replace

from ryan_library.functions.hydrology import kimberley_screening as kimberley
from ryan_library.functions.hydrology import wheatbelt_screening as wheatbelt
from ryan_library.functions.hydrology.arr1987 import screening as arr1987
from ryan_library.functions.hydrology.arr1987.equations import index_flood
from ryan_library.functions.hydrology.arr1987.rainfall import rainfall_requests
from ryan_library.functions.hydrology.flavell import kimberley as kimberley_flow
from ryan_library.functions.hydrology.flavell import wheatbelt as wheatbelt_flow
from ryan_library.functions.hydrology.units import Quantity
from tests.functions.hydrology.regional_benchmarks.test_inputs import PRM, scenario
from tests.functions.hydrology.test_kimberley_screening import example as kimberley_example
from tests.functions.hydrology.test_wheatbelt_screening import example as wheatbelt_example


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
