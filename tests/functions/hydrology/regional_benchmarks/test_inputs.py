"""Synthetic qualification checks. No source files or project data."""

from dataclasses import replace
from datetime import date
from hashlib import sha256
from pathlib import Path

import pytest

from ryan_library.functions.hydrology import leinster_screening as gf
from ryan_library.functions.hydrology.arr1987.catalogue import METHODS
from ryan_library.functions.hydrology.arr1987.rainfall import rainfall_requests
from ryan_library.functions.hydrology.arr1987.screening import Quantity, Review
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
