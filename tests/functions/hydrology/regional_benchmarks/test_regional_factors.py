"""Fixed targets from independent JS log sums (MRWA 2.1-2.2 and ARR87 Book IV)."""

from dataclasses import replace
from datetime import date
from hashlib import sha256
from itertools import pairwise
from math import log
from pathlib import Path

import pytest

from ryan_library.functions.hydrology.arr1987.catalogue import ARIS
from ryan_library.functions.hydrology.arr1987.equations import index_flood, rational
from ryan_library.functions.hydrology.arr1987.rainfall import rainfall_requests
from ryan_library.functions.hydrology.arr1987.screening import Quantity, Review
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


@pytest.mark.parametrize(
    ("branch", "index_targets", "rational_targets"),
    [
        (
            "SW_JARRAH_LATERITE",
            [6.8516380352, 10.1404242921, 13.1551450276, 16.717996806, 22.2678236145],
            [38.3788455995, 66.9363330731, 100.7318782139, 141.5282888905, 211.2011713218],
        ),
        (
            "SW_JARRAH_LOAM",
            [14.7357183997, 25.7875071995, 37.5760819193, 51.575014399, 75.1521638385],
            [80.0828199566, 168.5954104351, 280.9923507251, 421.4885260876, 665.0152300494],
        ),
        (
            "SW_KARRI_LOAM",
            [8.7036471254, 13.1425071593, 16.8850754232, 20.8887531009, 26.5461237324],
            [47.6164454802, 82.2739849119, 120.5479632409, 162.7397503752, 233.0593955991],
        ),
        (
            "WB_LOAM_CLEARED",
            [7.6831164493, 16.0064926028, 29.4519463891, 51.700971107, 97.6396048769],
            [13.4478668154, 31.9796832805, 65.599350319, 126.2787493641, 240.5309511697],
        ),
        (
            "WB_LOAM_LATERITE",
            [3.8890505481, 7.7781010962, 13.6894579293, 23.7232083434, 43.9462711935],
            [8.5836255576, 20.0617295009, 39.9238398027, 72.3619596424, 131.7486713489],
        ),
        (
            "PILBARA",
            [50.9844998369, 101.9689996738, 184.5638894095, 326.300798956, 642.4046979447],
            [56.2546488774, 123.1976810415, 248.6455480381, 506.2918398966, 975.0805805416],
        ),
        (
            "KIMBERLEY",
            [123.1251793812, 194.5377834222, 264.7191356695, 350.9067612363, 477.7256959989],
            [88.3359336741, 162.7851142154, 257.9347546516, 375.1384334047, 584.2269877757],
        ),
        (
            "SW_LOW_JARRAH_SAND",
            [6.8516380352, 10.1404242921, 13.1551450276, 16.717996806, 22.2678236145],
            [38.3788455995, 66.9363330731, 100.7318782139, 141.5282888905, 211.2011713218],
        ),
        (
            "SW_KARRI_CLEARED",
            [14.7357183997, 25.7875071995, 37.5760819193, 51.575014399, 75.1521638385],
            [80.0828199566, 168.5954104351, 280.9923507251, 421.4885260876, 665.0152300494],
        ),
        (
            "WB_SAND",
            [3.8890505481, 7.7781010962, 13.6894579293, 23.7232083434, 43.9462711935],
            [8.5836255576, 20.0617295009, 39.9238398027, 72.3619596424, 131.7486713489],
        ),
        (
            "WB_ALBANY_SAND",
            [3.8890505481, 7.7781010962, 13.6894579293, 23.7232083434, 43.9462711935],
            [8.5836255576, 20.0617295009, 39.9238398027, 72.3619596424, 131.7486713489],
        ),
        ("MITCHELL_PLATEAU", None, [88.3359336741, 162.7851142154, 257.9347546516, 375.1384334047, 584.2269877757]),
    ],
)
def test_regional_series(
    tmp_path: Path, branch: str, index_targets: list[float] | None, rational_targets: list[float]
) -> None:
    key = f"ARR1987_{branch}_IFM"
    site = scenario(key)
    if index_targets is None:
        with pytest.raises(ValueError):
            index_flood(site, key, 10)
    else:
        results = [index_flood(site, key, y) for y in ARIS]
        assert [r.flow_m3s for r in results] == pytest.approx(index_targets, abs=5.1e-11)
        assert all(r.status == "COMPARISON_ONLY" for r in results)
    key = f"ARR1987_{branch}_PRM"
    site = scenario(key)
    if branch in ("SW_JARRAH_LATERITE", "SW_LOW_JARRAH_SAND"):
        site = replace(site, quantities={**site.quantities, "clearing_percent": Quantity(60, "%")})
    raw = tmp_path / "rain.txt"
    rain = synthetic_rain(site, key, raw)
    series = [rational(site, key, y, rainfall=rain, centroid=CENTROID, raw_path=raw) for y in ARIS]
    assert [r.flow_m3s for r in series] == pytest.approx(rational_targets, abs=5.1e-11)
    assert all(r.status == "COMPARISON_ONLY" for r in series)
    assert all(a.flow_m3s < b.flow_m3s for a, b in pairwise(series))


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


def test_missing_jarrah_factor(tmp_path: Path) -> None:
    key = "ARR1987_SW_JARRAH_LATERITE_PRM"
    site = scenario(key)
    raw = tmp_path / "rain.txt"
    rain = synthetic_rain(site, key, raw)
    with pytest.raises(ValueError, match="zero-clearing"):
        rational(site, key, 2, rainfall=rain, centroid=CENTROID, raw_path=raw)
    assert rational(site, key, 10, rainfall=rain, centroid=CENTROID, raw_path=raw).flow_m3s > 0


@pytest.mark.parametrize("ari", [1, 100, True, 10.0])
def test_wrong_event(ari: int) -> None:
    key = "ARR1987_PILBARA_IFM"
    with pytest.raises(ValueError):
        index_flood(scenario(key), key, ari)


@pytest.mark.parametrize(
    ("area", "mar", "expected"),
    [
        (40.5, 230, [18.0820668054, 35.6116185905, 62.8899753488, 107.6814303711, 203.2769564101]),
        (100, 300, [50.9844998369, 101.9689996738, 184.5638894095, 326.300798956, 642.4046979447]),
        (316.22776601683796, 300, [114.4389276792, 233.5974829377, 437.7320148903, 803.792611917, 1647.9801611105]),
        (502.9, 300, [158.5143325567, 326.2382933364, 619.9324237536, 1155.8848101097, 2408.9161878286]),
        (1000, 300, [256.8676403664, 535.14091743, 1038.1733798141, 1980.0213944909, 4227.6132476968]),
        (10000, 400, [1994.7270763629, 4336.3632094846, 9019.635475728, 18429.5436403097, 42929.9957738979]),
    ],
)
def test_pilbara_piecewise(area: float, mar: float, expected: list[float]) -> None:
    key = "ARR1987_PILBARA_IFM"
    site = scenario(key)
    site = replace(
        site, quantities={**site.quantities, "area_km2": Quantity(area, "km²"), "mar_mm": Quantity(mar, "mm/year")}
    )
    results = [index_flood(site, key, y) for y in ARIS]
    flows = tuple(r.flow_m3s for r in results)
    assert flows == pytest.approx(expected, abs=1e-10, rel=1e-13)
    assert results[1].factor is not None
    assert results[1].factor.value == 1.0
    if area == 502.9:
        assert flows == pytest.approx((160, 326, 620, 1160, 2410), rel=0.01)


def test_arid_legacy_comparison(tmp_path: Path) -> None:
    key = "ARR1987_EASTERN_GOLDFIELDS_PRM"
    site = scenario(key)
    site = replace(
        site, quantities={**site.quantities, "area_km2": Quantity(5, "km²"), "mainstream_length_km": Quantity(4, "km")}
    )
    raw = tmp_path / "arid.txt"
    rain = synthetic_rain(site, key, raw)
    results = [rational(site, key, y, rainfall=rain, centroid=CENTROID, raw_path=raw) for y in ARIS]
    assert [r.flow_m3s for r in results] == pytest.approx(
        [1.0961900754, 3.3852928800, 6.4481769142, 10.3170830627, 17.4100776684], abs=5.1e-11
    )
    assert all("single source site" in r.warnings[0] for r in results)
    with pytest.raises(ValueError):
        rational(replace(site, physical_status="unknown"), key, 2, rainfall=rain, centroid=CENTROID, raw_path=raw)
