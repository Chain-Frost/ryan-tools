"""Synthetic qualification checks. No source files or project data."""

from dataclasses import replace
from datetime import date
from hashlib import sha256
from math import sqrt
from pathlib import Path

import pytest

from ryan_library.functions.hydrology import leinster_screening as gf
from ryan_library.functions.hydrology.arr1987.catalogue import METHODS
from ryan_library.functions.hydrology.arr1987.rainfall import rainfall_requests
from ryan_library.functions.hydrology.arr1987.screening import Quantity, Review, screen
from ryan_library.functions.hydrology.rainfall_inputs import Location, Receipt
from ryan_library.functions.hydrology.rainfall_inputs.legacy_arr87 import ARR87Curve, qualify_arr87_continuous_curves

SITE = gf.Review(
    "S1",
    2,
    2.5,
    "synthetic",
    "leinster",
    "representative_incised_channel",
    "synthetic",
    8,
    "equal_area_mainstream",
    "synthetic",
)
NO_SLOPE = replace(
    SITE, eas_m_per_km=None, slope_method="", slope_reference="", missing_slope_reason="Synthetic absence"
)


@pytest.mark.parametrize("ari", gf.ARIS)
def test_branches(ari: int) -> None:
    a = gf.screen(SITE, gf.SLOPE, ari)
    b = gf.screen(NO_SLOPE, gf.NO_SLOPE, ari)
    assert a.flow_m3s is b.flow_m3s is None
    assert a.findings == b.findings == ("METHOD_NOT_QUALIFIED",)
    assert a.equation == 32 + gf.ARIS.index(ari)
    assert b.equation == 38 + gf.ARIS.index(ari)
    assert a.raw_shape == b.raw_shape == 3.125
    assert a.area_sqrt_eas == sqrt(32)
    assert b.area_sqrt_eas is None


@pytest.mark.parametrize(
    ("review", "reason"),
    [
        (replace(SITE, area_km2=True), "AREA_REVIEW"),
        (replace(SITE, area_km2=28), "AREA_REVIEW"),
        (replace(SITE, area_km2=float("inf")), "AREA_REVIEW"),
        (replace(SITE, mainstream_length_km=0), "LENGTH_REVIEW"),
        (replace(SITE, mainstream_length_km=1), "SHAPE_REVIEW"),
        (replace(SITE, area_km2=20, mainstream_length_km=8), "COMPOSITE_REVIEW"),
        (replace(SITE, eas_m_per_km=float("nan")), "SLOPE_REVIEW"),
        (replace(SITE, slope_method="endpoint"), "SLOPE_REVIEW"),
        (NO_SLOPE, "MISSING_SLOPE_EVIDENCE"),
        (replace(SITE, physical_class="salt_pan"), "PHYSICAL_REVIEW"),
        (replace(SITE, region="goldfields"), "REGION_REVIEW"),
        (replace(SITE, geometry_held=True), "GEOMETRY_HELD"),
    ],
)
def test_leinster_review(review: gf.Review, reason: str) -> None:
    assert reason in gf.screen(review, gf.SLOPE, 20).findings


def test_no_bypass() -> None:
    assert "SLOPE_CONFLICT" in gf.screen(SITE, gf.NO_SLOPE, 20).findings
    assert "MISSING_SLOPE_EVIDENCE" in gf.screen(replace(NO_SLOPE, missing_slope_reason=""), gf.NO_SLOPE, 20).findings
    assert gf.screen(SITE, gf.SLOPE, 200).equation is None
    assert gf.screen(SITE, "unknown", 20).equation is None


PRM = "ARR1987_PILBARA_PRM"


def scenario(method_id: str) -> Review:
    method = METHODS[method_id]
    # Representative synthetic values for the marginal input checks only.
    mar = {
        "south_west": 1050,
        "wheatbelt": 500,
        "pilbara": 300,
        "kimberley": 650,
        "gascoyne": 250,
        "arid_interior": 250,
    }[method.region]
    clearing = 40
    if "KARRI_LOAM" in method_id:
        mar, clearing = 1200, 10
    if "ALBANY" in method_id:
        mar = 700
    if "MITCHELL" in method_id:
        mar = 1200
    if "WB_LOAM_CLEARED" in method_id:
        clearing = 80
    return Review(
        "F",
        (method.region,),
        "confirmed",
        "fixture",
        method.physical_class,
        "confirmed",
        "fixture",
        "fixture",
        "equal_area_mainstream",
        "fixture",
        {
            "area_km2": Quantity(100, "km²"),
            "mainstream_length_km": Quantity(20, "km"),
            "eas_m_per_km": Quantity(3, "m/km"),
            "mar_mm": Quantity(mar, "mm/year"),
            "clearing_percent": Quantity(clearing, "%"),
        },
        "ARR1987_chart",
        "fixture",
        "ARR1987",
        "fixture",
        "input_checks_passed_not_engineering_approved",
    )


@pytest.mark.parametrize("key", sorted(METHODS))
def test_request_matrix(key: str) -> None:
    method = METHODS[key]
    site = scenario(key)
    assert screen(site, key, 10).flow_m3s is None
    if not method.source_available:
        with pytest.raises(ValueError):
            rainfall_requests(site, key)
    elif method.family == "IFM":
        assert not rainfall_requests(site, key)
    else:
        requests = rainfall_requests(site, key)
        assert tuple(e.ari_year for e in requests) == (2, 5, 10, 20, 50)
        hours = {
            "south_west": 27.772308439662247,
            "wheatbelt": 4.3733435237623945,
            "arid_interior": 4.3733435237623945,
            "pilbara": 3.222463649088079,
            "kimberley": 3.222463649088079,
        }[method.region]
        assert all(e.duration_hours == pytest.approx(hours, rel=1e-12) for e in requests)


def test_exact_historical_handoff(tmp_path: Path) -> None:
    review = scenario(PRM)
    with pytest.raises(ValueError):
        rainfall_requests(replace(review, ifd_basis="BoM2016"), PRM)
    with pytest.raises(ValueError):
        rainfall_requests(replace(review, mar_basis="modern"), PRM)
    with pytest.raises(ValueError):
        rainfall_requests(replace(review, regions=("pilbara", "kimberley")), PRM)
    point = Location(-21, 118, "EPSG:4283", "point")
    today = date(2026, 12, 9)
    raw = tmp_path / "fixture.txt"
    raw.write_bytes(b"synthetic inverse duration curve")
    receipt = Receipt(
        "ARR1987_polynomial",
        "BoM ARR87 coefficients",
        "ARR1987",
        "fixture",
        "https://example.org",
        "synthetic",
        point,
        today,
        today,
        sha256(raw.read_bytes()).hexdigest(),
        "fixture",
        ("fixture",),
        "ln(mm/h) coefficients A-G; ln(hours)",
        True,
    )
    events = rainfall_requests(review, PRM)
    result = qualify_arr87_continuous_curves(
        [ARR87Curve(e.ari_year, (0, -1, 0, 0, 0, 0, 0)) for e in events],
        receipt,
        raw,
        requested=point,
        events=events,
        required_provider_version="fixture",
        as_of=today,
        max_age_days=1,
    )
    assert len(result.rows) == 5
    for row in result.rows:
        assert row.intensity_mm_per_hour == pytest.approx(1 / (0.56 * 100**0.38), rel=1e-14)
        assert row.depth_mm == pytest.approx(1)
