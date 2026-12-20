"""Use synthetic polygons only. No implied WA boundary dataset."""

from dataclasses import replace
from pathlib import Path

import pytest

from ryan_library.functions.hydrology.arr1987.screening import Quantity
from ryan_library.functions.hydrology.regional_methods import (
    Inputs,
    Rain,
    Region,
    compare_methods,
    map_regions,
    suggest_methods,
)
from ryan_library.orchestrators.hydrology.regional_flow_workflow import read_catchments

from .test_inputs import SITE, scenario
from .test_regional_factors import CENTROID, synthetic_rain

REGIONS = (Region("pilbara", "map", True), Region("wheatbelt", "map", False, 5), Region("kimberley", "map", False, 10))
KEY = "ARR1987_PILBARA_IFM"
OTHER = "ARR1987_WB_LOAM_LATERITE_IFM"


def test_distances() -> None:
    geometry = pytest.importorskip("shapely.geometry")
    site = geometry.box(0, 0, 1000, 1000)
    zones = {
        "pilbara": geometry.box(-1, -1, 2000, 2000),
        "wheatbelt": geometry.box(6000, 0, 7000, 1000),
        "flavell_pilbara": geometry.box(900, 900, 1100, 1100),
        "leinster": geometry.box(1000, 0, 2000, 1000),
    }
    mapped = map_regions(site, zones, source="synthetic", crs="EPSG:28350")
    assert [r.distance_km for r in mapped] == [0, 5, 0, 0]
    assert [r.covers_catchment for r in mapped] == [True, False, False, False]
    assert {r.region.name for r in suggest_methods(mapped, nearby_km=0)} == {"pilbara", "flavell_pilbara", "leinster"}
    with pytest.raises(ValueError):
        map_regions(site, zones, source="degrees", crs="EPSG:4326")
    with pytest.raises(ValueError):
        map_regions(geometry.Point(1, 1), zones, source="bad", crs="EPSG:28350")


def test_scope() -> None:
    site = Inputs("F", arr1987=scenario(KEY))
    shortlist = compare_methods(site, REGIONS, 20, nearby_km=5)
    assert all(row.result is None for row in shortlist)
    assert {r.suggestion.method for r in shortlist if r.state == "suggested"} == {KEY, OTHER}
    assert all(r.suggestion.region.name != "kimberley" for r in shortlist)
    inside = compare_methods(site, REGIONS, 20, nearby_km=5, mode="applicable")
    nearby = compare_methods(site, REGIONS, 20, nearby_km=5, mode="nearby")
    assert inside + nearby == compare_methods(site, REGIONS, 20, nearby_km=5, mode="both")
    assert all(r.suggestion.category == "applicable" for r in inside)
    assert all(r.suggestion.category == "nearby" for r in nearby)
    assert {r.suggestion.method for r in inside + nearby if r.result} == {KEY, OTHER}
    assert all(r.reason for r in nearby if r.state == "blocked")
    assert any(r.result and "Fringe" in r.result.warnings[0] for r in nearby)
    assert not compare_methods(site, REGIONS, 20, nearby_km=4.9999, mode="nearby")


def test_crossing() -> None:
    review = replace(scenario(KEY), regions=("pilbara", "wheatbelt"), region_status="crossing")
    site = Inputs("F", arr1987=review)
    crossed = (Region("pilbara", "map", False), Region("wheatbelt", "map", False))
    assert not compare_methods(site, crossed, 5, nearby_km=0, mode="applicable")
    assert {r.suggestion.method for r in compare_methods(site, crossed, 5, nearby_km=0, mode="nearby") if r.result} == {
        KEY,
        OTHER,
    }
    for bad in (
        replace(review, region_status="uncertain"),
        replace(review, physical_status="unknown"),
        replace(review, mar_basis="modern"),
    ):
        assert all(
            row.state == "blocked"
            for row in compare_methods(Inputs("F", arr1987=bad), crossed, 5, nearby_km=0, mode="both")
        )


def test_fringe_rain(tmp_path: Path) -> None:
    key = "ARR1987_WB_LOAM_LATERITE_PRM"
    # The same duration and site are used in the independent rainfall qualification.
    raw = tmp_path / "rain.txt"
    review = scenario(key)
    rainfall = Rain(synthetic_rain(review, key, raw), CENTROID, raw)
    site = Inputs("F", arr1987=replace(review, regions=("pilbara",)), rainfall={key: rainfall})
    results = compare_methods(site, REGIONS, 10, nearby_km=5, mode="nearby")
    flow = next(row.result for row in results if row.suggestion.method == key)
    assert flow
    assert flow.flow_m3s == pytest.approx(39.9238398027)
    assert "Fringe" in flow.warnings[0]
    bad = replace(review, quantities={**review.quantities, "mar_mm": Quantity(290, "mm/year")})
    assert all(
        r.result is None for r in compare_methods(replace(site, arr1987=bad), REGIONS, 10, nearby_km=5, mode="nearby")
    )


def test_existing_pilbara() -> None:
    source = Path(__file__).parents[3] / "fixtures" / "regional-flow" / "synthetic_catchments.csv"
    c = next(x for x in read_catchments(source) if x.identifier == "NODE")
    rows = compare_methods(
        Inputs("NODE", pilbara_site=c), [Region("flavell_pilbara", "review", True)], 20, nearby_km=0, mode="both"
    )
    assert len(rows) == 2
    assert all(r.result and r.result.flow_m3s > 0 for r in rows)


def test_fringe_leinster() -> None:
    rows = compare_methods(
        Inputs("S1", leinster=replace(SITE, region="arid_interior")),
        [Region("leinster", "review", False, 2)],
        20,
        nearby_km=2,
        mode="both",
    )
    assert rows[0].result
    assert rows[0].result.flow_m3s == pytest.approx(4.3426640738)
    assert rows[1].state == "blocked"
    with pytest.raises(ValueError):
        compare_methods(Inputs("different", leinster=SITE), REGIONS, 5, nearby_km=5)


@pytest.mark.parametrize("radius", [True, -1, float("nan"), float("inf")])
def test_bad_distance(radius: float) -> None:
    with pytest.raises(ValueError):
        suggest_methods(REGIONS, nearby_km=radius)


def test_cross_method_geometry_conflict() -> None:
    site = Inputs("F", arr1987=scenario(KEY), leinster=replace(SITE, catchment_id="F"))
    with pytest.raises(ValueError, match="area_km2"):
        compare_methods(site, REGIONS, 20, nearby_km=5, mode="both")
