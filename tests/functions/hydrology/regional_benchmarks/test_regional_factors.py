"""Check validation of historical rainfall for ARR1987 rational estimates."""

from dataclasses import replace
from datetime import date
from hashlib import sha256
from math import log
from pathlib import Path

import pytest

from ryan_library.functions.hydrology.arr1987.catalogue import ARIS
from ryan_library.functions.hydrology.arr1987.equations import rational
from ryan_library.functions.hydrology.arr1987.rainfall import rainfall_requests
from ryan_library.functions.hydrology.arr1987.screening import Review
from ryan_library.functions.hydrology.rainfall_inputs import Location, Receipt
from ryan_library.functions.hydrology.rainfall_inputs.legacy_arr87 import (
    ARR87ContinuousResult,
    ARR87Curve,
    qualify_arr87_continuous_curves,
)

from .test_inputs import scenario

CENTROID = Location(-21, 118, "EPSG:4283", "centroid")


def synthetic_rain(site: Review, key: str, path: Path) -> ARR87ContinuousResult:
    today = date(2026, 12, 9)
    events = rainfall_requests(site, key)
    curves = [ARR87Curve(y, (log(i), 0, 0, 0, 0, 0, 0)) for y, i in zip(ARIS, (12, 18, 24, 30, 40), strict=True)]
    path.write_text(repr(curves), encoding="utf-8")
    receipt = Receipt(
        "ARR1987_polynomial",
        "BoM ARR87 coefficients",
        "ARR1987",
        "fixture",
        "https://example.org",
        "synthetic",
        replace(CENTROID, role="point"),
        today,
        today,
        sha256(path.read_bytes()).hexdigest(),
        "fixture",
        ("fixture",),
        "ln(mm/h) coefficients A-G; ln(hours)",
        True,
    )
    return qualify_arr87_continuous_curves(
        curves,
        receipt,
        path,
        requested=CENTROID,
        events=events,
        required_provider_version="fixture",
        as_of=today,
        max_age_days=1,
    )


def test_wrong_rainfall(tmp_path: Path) -> None:
    key = "ARR1987_PILBARA_PRM"
    site = scenario(key)
    raw = tmp_path / "rain.txt"
    rain = synthetic_rain(site, key, raw)
    for bad in (
        replace(rain, reference_only=True),
        replace(rain, rows=rain.rows[1:]),
        replace(rain, receipt=replace(rain.receipt, data_version="2016")),
        replace(rain, rows=(replace(rain.rows[0], intensity_mm_per_hour=100),)),
        replace(rain, rows=rain.rows * 2),
        replace(rain, requested=replace(CENTROID, longitude=119)),
    ):
        with pytest.raises(ValueError):
            rational(site, key, 2, rainfall=bad, centroid=CENTROID, raw_path=raw)
    with pytest.raises(ValueError):
        rational(replace(site, catchment_id="other"), key, 2, rainfall=rain, centroid=CENTROID, raw_path=raw)
    raw.write_bytes(b"modified")
    with pytest.raises(ValueError):
        rational(site, key, 2, rainfall=rain, centroid=CENTROID, raw_path=raw)
