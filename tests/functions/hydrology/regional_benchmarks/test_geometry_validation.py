"""Regional comparisons distinguish engineering holds and method-specific input requirements."""

from dataclasses import replace
from pathlib import Path

import pytest

from ryan_library.functions.hydrology import flavell
from ryan_library.functions.hydrology import kimberley_screening as kimberley
from ryan_library.functions.hydrology import leinster_screening as leinster
from ryan_library.functions.hydrology import regional_methods as regional
from ryan_library.functions.hydrology.arr1987.equations import index_flood
from ryan_library.functions.hydrology.arr1987.screening import Quantity
from ryan_library.functions.hydrology.regional_flow import methods as pilbara
from ryan_library.functions.hydrology.regional_schema import CATCHMENT_FIELDS
from ryan_library.orchestrators.hydrology.regional_batch import compare_catchments, pilbara_sites
from ryan_library.orchestrators.hydrology.regional_flow_workflow import rffe_request, write_rows
from ryan_library.orchestrators.hydrology.regional_hydrology_workflow import geometry_holds
from tests.functions.hydrology.test_kimberley_screening import geometry_row, mapped_review
from tests.functions.hydrology.test_wheatbelt_screening import example as wheatbelt_review

from .test_inputs import SITE as LEINSTER_REVIEW
from .test_inputs import scenario

SOURCE = Path(__file__).parents[3] / "fixtures" / "regional-flow" / "synthetic_catchments.csv"
ARR87_METHOD = "ARR1987_PILBARA_IFM"


@pytest.mark.parametrize("field", ["geometry_source", "slope_source"])
@pytest.mark.parametrize(
    "marker", ["ENGINEERING HOLD; field review", "engineering hold", "Engineering_Hold: field review"]
)
def test_legacy_geometry_hold_reaches_all_catchment_boundaries(tmp_path: Path, field: str, marker: str) -> None:
    row = geometry_row()
    assert flavell.kimberley(mapped_review(row), kimberley.SLOPE, 5).flow_m3s > 0
    held = mapped_review({**row, field: marker})
    assert held.geometry_held
    assert held.quantities == {}
    with pytest.raises(ValueError, match="geometry held"):
        flavell.kimberley(held, kimberley.SLOPE, 5)

    catchment = pilbara_sites(SOURCE)[0].inputs.pilbara_site
    assert catchment is not None
    populated = {**catchment.values, field: marker}
    for method in pilbara.METHODS:
        result = pilbara.calculate(pilbara.Catchment(populated), method, allow_extrapolation=True)
        assert not result.flows
        assert result.status == "MISSING_INPUT"
        assert marker in result.reason
    with pytest.raises(pilbara.InputError, match="Held geometry"):
        rffe_request(pilbara.Catchment(populated))

    path = tmp_path / "populated.csv"
    write_rows(path, CATCHMENT_FIELDS, [populated])
    with pytest.raises(ValueError, match="Held geometry enriched"):
        geometry_holds(path)
    blank = tmp_path / "blank.csv"
    write_rows(blank, CATCHMENT_FIELDS, [dict.fromkeys(CATCHMENT_FIELDS, "") | {"catchment_id": "NODE", field: marker}])
    assert marker in geometry_holds(blank)["NODE"]


def test_populated_typed_reviews_with_legacy_hold_do_not_calculate() -> None:
    marker = "engineering hold pending profile review"

    kim = mapped_review(geometry_row())
    with pytest.raises(ValueError, match="geometry held"):
        flavell.kimberley(replace(kim, slope_reference=marker), kimberley.SLOPE, 5)
    assert flavell.leinster(LEINSTER_REVIEW, leinster.SLOPE, 20).flow_m3s > 0
    with pytest.raises(ValueError, match="GEOMETRY_HELD"):
        flavell.leinster(replace(LEINSTER_REVIEW, geometry_reference=marker), leinster.SLOPE, 20)
    wheat = wheatbelt_review()
    assert flavell.wheatbelt(wheat, 20).flow_m3s > 0
    with pytest.raises(ValueError, match="geometry held"):
        flavell.wheatbelt(replace(wheat, geometry_reference=marker), 20)
    arr = scenario(ARR87_METHOD)
    assert index_flood(arr, ARR87_METHOD, 20).flow_m3s > 0
    with pytest.raises(ValueError, match="geometry held"):
        index_flood(replace(arr, slope_source=marker), ARR87_METHOD, 20)


@pytest.mark.parametrize("length", ["bad", "NaN", "inf", "0", "-5"])
def test_invalid_pilbara_length_is_required_only_for_2000(length: str) -> None:
    site = pilbara_sites(SOURCE)[0]
    original = site.inputs.pilbara_site
    assert original is not None
    catchment = pilbara.Catchment({**original.values, "mainstream_length_km": length})
    inputs = replace(site.inputs, pilbara_site=catchment)
    assert regional.available_methods(inputs, site.regions, 20, nearby_km=0) == (pilbara.METHODS[1],)

    first, second = compare_catchments([replace(site, inputs=inputs)], [20], methods=pilbara.METHODS)
    assert first.flow_m3s is None
    assert first.outcome is not None
    assert first.outcome.state == "blocked"
    assert "mainstream_length_km" in first.error
    assert not second.error

    expected = pilbara.calculate(catchment, pilbara.METHODS[1])
    assert second.flow_m3s == expected.flows[20] == pytest.approx(610.006, abs=0.001)
    assert second.outcome is not None
    assert second.outcome.result is not None
    assert second.outcome.result.warnings == tuple(expected.warnings)
    assert any(warning.startswith("SUPPLEMENTARY_INPUT_INVALID: mainstream_length_km") for warning in expected.warnings)


def test_conflicting_valid_length_still_blocks_shared_geometry() -> None:
    site = pilbara_sites(SOURCE)[0]
    arr = scenario(ARR87_METHOD)
    arr = replace(
        arr,
        catchment_id=site.inputs.catchment_id,
        quantities={
            **arr.quantities,
            "area_km2": Quantity(1000, "km²"),
            "eas_m_per_km": Quantity(2, "m/km"),
            "mainstream_length_km": Quantity(60, "km"),
        },
    )
    inputs = replace(site.inputs, arr1987=arr)
    with pytest.raises(ValueError, match="Conflicting catchment input mainstream_length_km"):
        regional.compare_methods(inputs, site.regions, 20, nearby_km=0, methods=pilbara.METHODS)


def test_converted_inputs_reproduce_published_unit_arithmetic() -> None:
    review = scenario(ARR87_METHOD)
    converted = replace(
        review,
        quantities={
            **review.quantities,
            "area_km2": Quantity(10_000, "ha").to("km²"),
            "mainstream_length_km": Quantity(20_000, "m").to("km"),
            "eas_m_per_km": Quantity(0.3, "%").to("m/km"),
            "mar_mm": Quantity(0.3, "m/year").to("mm/year"),
        },
    )
    result = index_flood(converted, ARR87_METHOD, 20)
    # Independent Pilbara reference in test_pilbara_ifm_benchmarks, A=100 km² and P=300 mm/year.
    assert result.flow_m3s == pytest.approx(326.30079895603944, rel=1e-12)
    assert result.flow_in("L/s") == pytest.approx(326300.79895603944, rel=1e-12)
    with pytest.raises(ValueError, match="Incompatible units"):
        result.flow_in("mm/h")
    with pytest.raises(ValueError, match="Invalid numerical result"):
        replace(result, flow_m3s=True)
    assert result.inputs == index_flood(review, ARR87_METHOD, 20).inputs


def test_invalid_area_unit_is_local_to_the_declaring_method() -> None:
    site = pilbara_sites(SOURCE)[0]
    arr = scenario(ARR87_METHOD)
    arr = replace(
        arr,
        catchment_id=site.inputs.catchment_id,
        quantities={
            **arr.quantities,
            "area_km2": Quantity(100_000, "ha"),
            "eas_m_per_km": Quantity(2, "m/km"),
            "mainstream_length_km": Quantity(50, "km"),
        },
    )
    inputs = replace(site.inputs, arr1987=arr)
    rows = compare_catchments([replace(site, inputs=inputs)], [20], methods=pilbara.METHODS)
    assert all(row.flow_m3s is not None for row in rows)
    with pytest.raises(ValueError, match="km²"):
        index_flood(arr, ARR87_METHOD, 20)
