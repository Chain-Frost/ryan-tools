import hashlib
import json
from dataclasses import dataclass, replace
from pathlib import Path
from typing import cast

import pytest

from ryan_library.functions.hydrology.kimberley_screening import (
    AREA,
    ARIS,
    MAXIMUM,
    METHODS,
    RAIN_INPUT_CHECKS,
    SLOPE,
    Quantity,
    Rainfall,
    Review,
    rainfall_from_curve_result,
    review_from_geometry_row,
    screen,
    screen_events,
)


def example(ari: int = 20) -> Review:
    return Review(
        "SYNTHETIC",
        {
            "area_km2": Quantity(1000, "km²"),
            "mainstream_length_km": Quantity(60, "km"),
            "eas_m_per_km": Quantity(4, "m/km"),
            "latitude_deg": Quantity(-16, "degree"),
            "longitude_deg": Quantity(127, "degree"),
        },
        "synthetic geometry manifest",
        "equal_area_mainstream",
        "GDA94",
        "central_kimberley",
        "synthetic geographic review",
        "rugged_inland",
        "synthetic physical review",
        Rainfall(
            Quantity(230, "mm"),
            "ARR1987",
            1440,
            ari,
            "ARI_year",
            "centroid_point",
            "baseline",
            -16,
            127,
            "GDA94",
            "a" * 64,
            "synthetic receipt",
            "b" * 64,
            RAIN_INPUT_CHECKS,
        ),
    )


def statuses(review: Review, method: str = AREA, ari: int = 20, kind: str = "ARI_year") -> set[str]:
    result = screen(review, method, ari, kind)
    assert result.flow_m3s is None
    assert all(result.comparison_row()[key] is None for key in ("flow_m3s", "lower_m3s", "upper_m3s", "aep_percent"))
    return {finding.status for finding in result.findings}


@pytest.mark.parametrize(
    ("ari", "nominal", "area_eq", "slope_eq"),
    [(2, 50, 14, 20), (5, 20, 15, 21), (10, 10, 16, 22), (20, 5, 17, 23), (50, 2, 18, 24), (100, 1, 19, 25)],
)
def test_source_events(ari: int, nominal: int, area_eq: int, slope_eq: int) -> None:
    for method, equation in ((AREA, area_eq), (SLOPE, slope_eq)):
        result = screen(example(ari), method, ari)
        assert result.source_ari_years == ari
        assert result.nominal_aep_percent == nominal
        assert result.source_locator == f"p.8 eq {equation}"
        assert result.rainfall_required == (method == AREA or ari >= 10)
        assert result.status == "METHOD_NOT_QUALIFIED"
        assert statuses(example(ari), method, ari) == {"METHOD_NOT_QUALIFIED", "APPLICABILITY_UNVERIFIED"}


@pytest.mark.parametrize(("ari", "kind"), [(3, "ARI_year"), (200, "ARI_year"), (5, "AEP_percent"), (True, "ARI_year")])
def test_unsupported_events(ari: int, kind: str) -> None:
    result = screen(example(), AREA, ari, kind)
    assert result.status == "UNSUPPORTED_EVENT"
    assert result.source_ari_years is None
    assert result.nominal_aep_percent is None
    assert result.rainfall_required is None
    assert result.flow_m3s is None


def test_unknown_method() -> None:
    result = screen(example(), "ARR1987_KIMBERLEY_IFM", 20)
    assert result.status == "UNSUPPORTED_METHOD"
    assert result.source_locator == ""
    assert result.flow_m3s is None


@pytest.mark.parametrize("ari", [2, 5])
def test_low_event_slope_does_not_require_rainfall(ari: int) -> None:
    review = replace(example(ari), rainfall=None)
    assert "RAINFALL_UNAVAILABLE" not in statuses(review, SLOPE, ari)
    assert "RAINFALL_UNAVAILABLE" in statuses(review, AREA, ari)
    assert "RAINFALL_UNAVAILABLE" in statuses(review, MAXIMUM, ari)


def test_high_event_slope_requires_rainfall() -> None:
    assert "RAINFALL_UNAVAILABLE" in statuses(replace(example(), rainfall=None), SLOPE)


@pytest.mark.parametrize(
    "quantity",
    [
        Quantity(1000, "m²"),
        Quantity(-1, "km²"),
        Quantity(0, "km²"),
        Quantity(True, "km²"),
        Quantity("1000", "km²"),
        Quantity(float("inf"), "km²"),
        Quantity(float("nan"), "km²"),
        Quantity(10**1000, "km²"),
    ],
)
def test_invalid_area(quantity: Quantity) -> None:
    review = example()
    assert "INVALID_INPUT" in statuses(replace(review, quantities={**review.quantities, "area_km2": quantity}))


def test_missing_and_wrong_geometry() -> None:
    review = example()
    assert "MISSING_INPUT" in statuses(replace(review, quantities={}))
    assert "INVALID_INPUT" in statuses(
        replace(review, quantities={**review.quantities, "latitude_deg": Quantity(16, "degree")})
    )
    assert "INVALID_INPUT" in statuses(
        replace(review, quantities={**review.quantities, "eas_m_per_km": Quantity(0.004, "m/m")})
    )
    assert "APPLICABILITY_UNVERIFIED" in statuses(replace(review, slope_method="endpoint"))


def test_review_references_cannot_enable_method() -> None:
    review = example()
    assert "OUTSIDE_APPLICABILITY" in statuses(replace(review, region="western_kimberley"))
    assert "APPLICABILITY_UNVERIFIED" in statuses(replace(review, physical_class="wet_coastal"))
    assert "APPLICABILITY_UNVERIFIED" in statuses(replace(review, region_reference=""))
    assert "METHOD_NOT_QUALIFIED" in statuses(review)
    assert screen(review, AREA, 20).flow_m3s is None


@pytest.mark.parametrize(
    "changes",
    [
        {"edition": "BoM2016"},
        {"duration_min": 720},
        {"ari_years": 10},
        {"probability_kind": "AEP_percent"},
        {"spatial_basis": "areal"},
        {"adjustment": "climate_change"},
        {"latitude_deg": -17},
        {"longitude_deg": 128},
        {"datum": "GDA2020"},
    ],
)
def test_wrong_rainfall_source(changes: dict[str, object]) -> None:
    review = example()
    rain = review.rainfall
    assert rain is not None
    # Construct typed variants explicitly via the dataclass replacement API.
    assert "RAINFALL_SOURCE_MISMATCH" in statuses(replace(review, rainfall=replace(rain, **changes)))


def test_receipt_and_depth_checks() -> None:
    review = example()
    rain = review.rainfall
    assert rain is not None
    assert "RAINFALL_UNAVAILABLE" in statuses(replace(review, rainfall=replace(rain, receipt_sha256="bad")))
    assert "RAINFALL_UNAVAILABLE" in statuses(replace(review, rainfall=replace(rain, review_reference="")))
    assert "INVALID_INPUT" in statuses(replace(review, rainfall=replace(rain, depth=Quantity(230, "mm/h"))))


def test_diagnostics_and_repeatability() -> None:
    review = example()
    result = screen(review, AREA, 20)
    assert dict(result.diagnostics)["area_sqrt_eas"] == 2000
    assert dict(result.diagnostics)["shape_l2_over_a"] == 3.6
    assert dict(result.diagnostics)["declared_rainfall_depth_mm"] == 230
    assert result == screen(review, AREA, 20)
    assert "area_sqrt_eas" not in review.quantities
    assert result.rainfall_receipt_sha256 == "a" * 64


def test_held_sidecar_contract() -> None:
    fields = [
        "catchment_id",
        "method",
        "source_ari_years",
        "nominal_aep_percent",
        "aep_percent",
        "aep_convention",
        "flow_m3s",
        "lower_m3s",
        "upper_m3s",
        "status",
        "reason",
        "warnings",
        "source",
        "request_id",
    ]
    for method in METHODS:
        result = screen(example(), method, 20)
        row = result.comparison_row()
        assert list(row) == fields
        assert row["method"] == method
        assert row["source_ari_years"] == 20
        assert row["nominal_aep_percent"] == 5
        assert row["status"] == "METHOD_NOT_QUALIFIED"
        assert all(row[key] is None for key in ("flow_m3s", "lower_m3s", "upper_m3s", "aep_percent"))
        assert row["reason"]
        assert row["source"]
    assert "PAIR_UNAVAILABLE" in statuses(example(), MAXIMUM)


@pytest.mark.parametrize("status", ["", "reference_only", "approved", "unknown"])
def test_unqualified_rainfall_manifest(status: str) -> None:
    review = example()
    rain = review.rainfall
    assert rain is not None
    result = screen(replace(review, rainfall=replace(rain, qualification_status=status)), AREA, 20)
    assert "RAINFALL_UNAVAILABLE" in {f.status for f in result.findings}
    assert "declared_rainfall_depth_mm" not in dict(result.diagnostics)
    assert result.flow_m3s is None


def test_missing_manifest_hash() -> None:
    review = example()
    rain = review.rainfall
    assert rain is not None
    assert "RAINFALL_UNAVAILABLE" in statuses(replace(review, rainfall=replace(rain, manifest_sha256="")))


def test_trace_is_bound_to_declared_inputs(tmp_path: Path) -> None:
    review = example()
    result = screen(review, AREA, 20)
    raw = result.trace_json().encode("utf-8")
    assert result.trace_sha256 == hashlib.sha256(raw).hexdigest()
    payload = cast("dict[str, object]", json.loads(raw))
    assert payload["schema"] == "kimberley-screening-trace-v1"
    declared = cast("dict[str, object]", payload["declared_inputs"])
    rainfall = cast("dict[str, object]", declared["rainfall"])
    assert rainfall["raw_receipt_sha256"] == "a" * 64
    assert rainfall["manifest_sha256"] == "b" * 64
    assert rainfall["qualification_status"] == RAIN_INPUT_CHECKS
    assert rainfall["review_reference"] == "synthetic receipt"
    assert declared["region"] == "central_kimberley"
    assert declared["datum"] == "GDA94"
    assert cast("dict[str, object]", payload["result"])["flow_m3s"] is None
    assert result.trace_sha256 == screen(review, AREA, 20).trace_sha256
    reordered = replace(review, quantities=dict(reversed(tuple(review.quantities.items()))))
    assert result.trace_sha256 == screen(reordered, AREA, 20).trace_sha256
    assert result.trace_sha256 != screen(review, SLOPE, 20).trace_sha256
    assert result.trace_sha256 != screen(replace(review, physical_reference="different"), AREA, 20).trace_sha256
    path = tmp_path / "trace.json"
    assert result.write_trace(path) == result.trace_sha256
    assert path.read_bytes() == raw
    with pytest.raises(FileExistsError):
        result.write_trace(path)
    assert path.read_bytes() == raw


def test_alias_trace_retains_declared_geometry_and_rainfall() -> None:
    review = example()
    rain = review.rainfall
    assert rain is not None
    canonical = screen(review, AREA, 20)
    alternate = replace(
        review,
        quantities={**review.quantities, "area_km2": Quantity(1000, "km^2"), "latitude_deg": Quantity(-16, "deg")},
        rainfall=replace(rain, depth=Quantity(230, "millimeter")),
    )
    result = screen(alternate, AREA, 20)
    assert result.diagnostics == canonical.diagnostics
    assert result.findings == canonical.findings
    assert result.flow_m3s is None
    declared = cast("dict[str, object]", json.loads(result.input_snapshot_json))
    quantities = cast("dict[str, object]", declared["quantities"])
    assert quantities["area_km2"] == {"value": 1000, "unit": "km^2", "effective": {"value": 1000, "unit": "km²"}}
    rainfall = cast("dict[str, object]", declared["rainfall"])
    assert rainfall["depth"] == {"value": 230, "unit": "millimeter", "effective": {"value": 230, "unit": "mm"}}
    assert rainfall["raw_receipt_sha256"] == rain.receipt_sha256


def test_rejected_input_is_retained_without_nonstandard_json() -> None:
    review = example()
    bad = replace(review, quantities={**review.quantities, "area_km2": Quantity(float("nan"), "km²")})
    result = screen(bad, AREA, 20)
    assert result.flow_m3s is None
    assert "INVALID_INPUT" in {f.status for f in result.findings}
    assert '"nonfinite_float": "nan"' in result.trace_json()
    assert "NaN" not in result.trace_json()
    other = replace(review, quantities={**review.quantities, "area_km2": Quantity(-5, "km²")})
    assert result.trace_sha256 != screen(other, AREA, 20).trace_sha256


def test_snapshot_does_not_alias_mutable_input() -> None:
    review = example()
    quantities = dict(review.quantities)
    result = screen(replace(review, quantities=quantities), AREA, 20)
    original = result.trace_sha256
    quantities["area_km2"] = Quantity(2000, "km²")
    assert result.trace_sha256 == original
    assert screen(replace(review, quantities=quantities), AREA, 20).trace_sha256 != original


def geometry_row() -> dict[str, str]:
    return {
        "catchment_id": "SYNTHETIC",
        "region": "other",
        "region_evidence": "synthetic upstream region review",
        "area_km2": "1000",
        "centroid_lat_deg": "-16",
        "centroid_lon_deg": "127",
        "outlet_lat_deg": "-16.1",
        "outlet_lon_deg": "127.1",
        "coordinate_crs": "EPSG:4326",
        "mainstream_length_km": "60",
        "eas_m_per_km": "4",
        "slope_method": "equal_area_mainstream",
        "geometry_source": "synthetic manifest SHA256; reviewer; original warnings",
        "slope_source": "synthetic sealed outlet-first profile",
        "mar_mm": "",
        "rain_12h_50ari_mm": "",
        "rain_24h_50ari_mm": "",
        "rainfall_source": "",
    }


def mapped_review(row: dict[str, str]) -> Review:
    return review_from_geometry_row(
        row,
        region="central_kimberley",
        region_reference="separate synthetic Kimberley review",
        physical_class="rugged_inland",
        physical_reference="synthetic physical review",
    )


def test_reviewed_geometry_handoff() -> None:
    review = mapped_review(geometry_row())
    assert not review.geometry_held
    assert review.datum == "EPSG:4326"
    assert review.geometry_region == "other"
    assert review.region == "central_kimberley"
    assert review.slope_reference == "synthetic sealed outlet-first profile"
    result = screen(review, AREA, 20)
    assert dict(result.diagnostics)["area_sqrt_eas"] == 2000
    assert dict(result.diagnostics)["latitude_deg"] == -16
    assert result.flow_m3s is None


@pytest.mark.parametrize(
    "changes",
    [
        {"geometry_source": "ENGINEERING HOLD; original warnings"},
        {"slope_source": ""},
        {"region": "pilbara_typical"},
        {"coordinate_crs": "EPSG:7851"},
    ],
)
def test_held_geometry_cannot_be_enriched(changes: dict[str, str]) -> None:
    review = mapped_review({**geometry_row(), **changes})
    assert review.geometry_held
    assert not review.quantities
    rain = example().rainfall
    assert rain is not None
    records = screen_events(review, (rain,))
    assert len(records) == 18
    assert all(not r.diagnostics and r.flow_m3s is None for r in records)
    assert all("GEOMETRY_HELD" in {f.status for f in r.findings} for r in records)


@dataclass(frozen=True)
class FakeLocation:
    latitude: float
    longitude: float
    crs: str
    role: str


@dataclass(frozen=True)
class FakeReceipt:
    location: FakeLocation
    dataset: str = "ARR1987_polynomial"
    source_key: str = "BoM ARR87 coefficients"
    data_version: str = "ARR1987"
    provider_version: str = "synthetic-version"
    raw_sha256: str = "a" * 64


@dataclass(frozen=True)
class FakeEvent:
    duration_hours: float
    ari_year: int


@dataclass(frozen=True)
class FakeRow:
    event: FakeEvent
    depth_mm: float


@dataclass(frozen=True)
class FakeCurveResult:
    requested: FakeLocation
    receipt: FakeReceipt
    rows: tuple[FakeRow, ...]
    status: str = RAIN_INPUT_CHECKS

    def write_manifest(self, path: Path) -> str:
        raw = b"synthetic manifest bytes, not a verified rainfall payload"
        with path.open("xb") as stream:
            stream.write(raw)
        return hashlib.sha256(raw).hexdigest()


def curve_result() -> FakeCurveResult:
    return FakeCurveResult(
        FakeLocation(-16.001, 127, "EPSG:4326", "centroid"),
        FakeReceipt(FakeLocation(-16, 127, "EPSG:4326", "point")),
        (FakeRow(FakeEvent(24, 20), 230), FakeRow(FakeEvent(24, 100), 350)),
    )


def test_historical_handoff_and_batch(tmp_path: Path) -> None:
    source = curve_result()
    path = tmp_path / "historical.json"
    rainfall = rainfall_from_curve_result(source, path, review_reference="synthetic evidence")
    assert rainfall[0].latitude_deg == -16.001
    assert rainfall[0].sampled_latitude_deg == -16
    assert rainfall[0].manifest_sha256 == hashlib.sha256(path.read_bytes()).hexdigest()
    assert rainfall[0].receipt_sha256 == "a" * 64
    review = mapped_review({**geometry_row(), "centroid_lat_deg": "-16.001"})
    records = screen_events(review, rainfall)
    assert [(r.source_ari_years, r.method) for r in records] == [(a, m) for a in ARIS for m in METHODS]
    assert len(records) == 18
    assert all(r.flow_m3s is None for r in records)
    q20 = next(r for r in records if r.source_ari_years == 20 and r.method == AREA)
    assert dict(q20.diagnostics)["declared_rainfall_depth_mm"] == 230
    q50 = next(r for r in records if r.source_ari_years == 50 and r.method == AREA)
    assert "RAINFALL_UNAVAILABLE" in {f.status for f in q50.findings}
    with pytest.raises(FileExistsError):
        rainfall_from_curve_result(source, path, review_reference="synthetic evidence")
    with pytest.raises(ValueError, match="Duplicate"):
        screen_events(review, (rainfall[0], rainfall[0]))


def test_reference_only_remains_blocked(tmp_path: Path) -> None:
    source = replace(curve_result(), status="reference_only")
    rainfall = rainfall_from_curve_result(source, tmp_path / "reference.json", review_reference="synthetic")
    review = mapped_review({**geometry_row(), "centroid_lat_deg": "-16.001"})
    result = screen(replace(review, rainfall=rainfall[0]), AREA, 20)
    assert "RAINFALL_UNAVAILABLE" in {f.status for f in result.findings}
    assert result.flow_m3s is None


@pytest.mark.parametrize(
    "rows",
    [
        (),
        (FakeRow(FakeEvent(12, 20), 230),),
        (FakeRow(FakeEvent(24, 3), 230),),
        (FakeRow(FakeEvent(24, 20), 230), FakeRow(FakeEvent(24, 20), 230)),
    ],
)
def test_curve_event_mismatch_before_writing(tmp_path: Path, rows: tuple[FakeRow, ...]) -> None:
    path = tmp_path / "invalid.json"
    with pytest.raises(ValueError):
        rainfall_from_curve_result(replace(curve_result(), rows=rows), path, review_reference="synthetic")
    assert not path.exists()
