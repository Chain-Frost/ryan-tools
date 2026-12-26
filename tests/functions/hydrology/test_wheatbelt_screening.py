import hashlib
import json
from dataclasses import replace
from pathlib import Path
from typing import cast

import pytest

from ryan_library.functions.hydrology.wheatbelt_screening import (
    METHOD,
    RAIN_INPUT_CHECKS,
    Quantity,
    Rainfall,
    Review,
    required_rainfall_events,
    screen,
    screen_events,
)


def example(ari: int = 20) -> Review:
    rain = Rainfall(
        Quantity(65, "mm"),
        "ARR1987",
        720,
        min(ari, 20),
        "ARI_year",
        "centroid_point",
        "baseline",
        -32,
        117,
        "EPSG:4283",
        "synthetic grid",
        "a" * 64,
        "synthetic review",
        RAIN_INPUT_CHECKS,
        "synthetic-version",
        -32.0,
        117.0,
        "EPSG:4283",
        "b" * 64,
    )
    return Review(
        "SYNTHETIC",
        {
            "area_km2": Quantity(100, "km²"),
            "mainstream_length_km": Quantity(15, "km"),
            "eas_m_per_km": Quantity(4, "m/km"),
            "latitude_deg": Quantity(-32, "degree"),
            "longitude_deg": Quantity(117, "degree"),
        },
        "synthetic geometry",
        "equal_area_mainstream",
        "EPSG:4283",
        "reviewed_wheatbelt",
        "reviewed_loam",
        (Quantity(80, "%"), Quantity(20, "%"), Quantity(0, "%")),
        "reviewed_comparable",
        "reviewed_representative",
        "synthetic physical evidence",
        (
            rain,
            replace(rain, ari_years=50, depth=Quantity(80, "mm")),
            replace(rain, ari_years=50, duration_min=1440, depth=Quantity(100, "mm")),
        ),
    )


def statuses(review: Review, ari: int = 20) -> set[str]:
    result = screen(review, METHOD, ari)
    assert result.status == "METHOD_NOT_QUALIFIED"
    assert result.flow_m3s is None
    row = result.comparison_row()
    assert all(row[k] is None for k in ("aep_percent", "flow_m3s", "lower_m3s", "upper_m3s"))
    assert row["reason"]
    return {f.status for f in result.findings} - {"METHOD_NOT_QUALIFIED"}


@pytest.mark.parametrize(
    ("ari", "eq", "nominal"), [(2, 26, 50), (5, 27, 20), (10, 28, 10), (20, 29, 5), (50, 30, 2), (100, 31, 1)]
)
def test_events(ari: int, eq: int, nominal: int) -> None:
    review = example(ari)
    result = screen(review, METHOD, ari)
    assert result.source_ari_years == ari
    assert result.source_locator == f"p.10 eq {eq}"
    assert result.nominal_aep_percent == nominal
    assert statuses(review, ari) == ({"GROWTH_HELD"} if ari >= 50 else set())
    assert f"rain_720min_{min(ari, 20)}ari_mm" in dict(result.diagnostics)


@pytest.mark.parametrize(("ari", "kind"), [(500, "ARI_year"), (5, "AEP_percent"), (True, "ARI_year")])
def test_unsupported(ari: int, kind: str) -> None:
    result = screen(example(), METHOD, ari, kind)
    assert result.status == "UNSUPPORTED_EVENT"
    assert result.source_ari_years is None
    assert result.flow_m3s is None
    assert screen(example(), "ARR1987", 20).status == "UNSUPPORTED_METHOD"


@pytest.mark.parametrize(
    ("fractions", "expected"),
    [
        ((75, 25, 0), set[str]()),
        ((74.99, 25.01, 0), {"UNSUITABLE_CLEARING"}),
        ((70, 25, 5), {"CLEARING_REVIEW"}),
        ((70, 26, 4), {"UNSUITABLE_CLEARING"}),
        ((75, 10, 15), set[str]()),
        ((100, 0, 0), set[str]()),
        ((80, 25, 0), {"INVALID_CLEARING"}),
        ((105, -5, 0), {"INVALID_CLEARING"}),
        ((float("nan"), 20, 0), {"INVALID_CLEARING"}),
    ],
)
def test_clearing(fractions: tuple[float, float, float], expected: set[str]) -> None:
    a, b, c = fractions
    assert statuses(replace(example(), clearing=(Quantity(a, "%"), Quantity(b, "%"), Quantity(c, "%")))) == expected


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        ({"soil": "incompatible"}, "UNSUITABLE_SOIL"),
        ({"soil": "mixed"}, "SOIL_REVIEW"),
        ({"history": "unknown"}, "HISTORY_REVIEW"),
        ({"region": "location_only"}, "REGION_REVIEW"),
        ({"storage": "incompatible"}, "UNSUITABLE_STORAGE"),
        ({"storage": "unknown"}, "STORAGE_REVIEW"),
    ],
)
def test_physical(state: dict[str, str], expected: str) -> None:
    assert expected in statuses(replace(example(), **state))


@pytest.mark.parametrize(
    "area",
    [
        Quantity(0, "km²"),
        Quantity(True, "km²"),
        Quantity(100, "m²"),
        Quantity(float("nan"), "km²"),
        Quantity(10**1000, "km²"),
    ],
)
def test_invalid_geometry(area: Quantity) -> None:
    review = example()
    assert "INVALID_GEOMETRY" in statuses(replace(review, geometry={**review.geometry, "area_km2": area}))


@pytest.mark.parametrize(
    ("area", "length", "slope", "expected"),
    [
        (0.13, 0.495, 40.33, {"SAMPLE_REVIEW"}),
        (6840, 150, 0.9, set[str]()),
        (6840, 150, 1, {"SAMPLE_REVIEW"}),
        (6840.01, 150, 0.9, {"SAMPLE_REVIEW"}),
        (100, 10, 4, {"SAMPLE_REVIEW"}),
    ],
)
def test_joint_marginals(area: float, length: float, slope: float, expected: set[str]) -> None:
    review = example()
    geometry = {
        **review.geometry,
        "area_km2": Quantity(area, "km²"),
        "mainstream_length_km": Quantity(length, "km"),
        "eas_m_per_km": Quantity(slope, "m/km"),
    }
    assert statuses(replace(review, geometry=geometry)) == expected


@pytest.mark.parametrize(
    "changes",
    [
        {"edition": "BoM2016"},
        {"duration_min": 1440},
        {"ari_years": 10},
        {"probability_kind": "AEP_percent"},
        {"spatial_basis": "areal"},
        {"adjustment": "CC"},
        {"latitude_deg": -31},
        {"datum": "GDA2020"},
        {"grid_reference": ""},
        {"receipt_sha256": "bad"},
        {"depth": Quantity(float("nan"), "mm")},
        {"depth": Quantity(5, "mm/h")},
        {"qualification_status": "reference_only"},
        {"qualification_status": "declared_only"},
        {"provider_version": "unversioned"},
        {"manifest_sha256": "bad"},
        {"sampled_latitude_deg": None},
        {"sampled_longitude_deg": float("nan")},
        {"sampled_datum": "EPSG:7844"},
    ],
)
def test_rainfall(changes: dict[str, object]) -> None:
    review = example()
    rain, *context = review.rainfall
    assert "RAINFALL_REVIEW" in statuses(replace(review, rainfall=(replace(rain, **changes), *context)))


def test_missing_duplicate_and_context() -> None:
    review = example(50)
    assert "RAINFALL_REVIEW" in statuses(replace(review, rainfall=()), 50)
    assert "RAINFALL_REVIEW" in statuses(replace(review, rainfall=(*review.rainfall, review.rainfall[0])), 50)
    anchor, context, long = review.rainfall
    rain = (anchor, replace(context, depth=Quantity(90, "mm")), long)
    assert "SAMPLE_REVIEW" in statuses(replace(review, rainfall=rain), 50)


def test_deterministic_held_sidecar() -> None:
    review = example()
    result = screen(review, METHOD, 20)
    assert result == screen(review, METHOD, 20)
    assert dict(result.diagnostics)["shape_l2_over_a"] == 2.25
    assert dict(result.diagnostics)["area_sqrt_eas"] == 200
    assert len(result.rainfall_receipt_hashes) == 3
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
    assert list(result.comparison_row()) == fields
    assert "shape_l2_over_a" not in review.geometry


def test_exact_rainfall_event_union() -> None:
    events = {event for ari in (2, 5, 10, 20, 50, 100) for event in required_rainfall_events(ari)}
    assert events == {(720, 2), (720, 5), (720, 10), (720, 20), (720, 50), (1440, 50)}
    assert required_rainfall_events(50) == required_rainfall_events(20)
    assert required_rainfall_events(100) == required_rainfall_events(20)


@pytest.mark.parametrize(("frequency", "kind"), [(500, "ARI_year"), (20, "AEP_percent"), (True, "ARI_year")])
def test_rainfall_request_does_not_invent_event(frequency: int, kind: str) -> None:
    with pytest.raises(ValueError, match="source ARI"):
        required_rainfall_events(frequency, kind)


def batch_review() -> Review:
    review = example()
    anchor, context, long = review.rainfall
    direct = tuple(
        replace(anchor, ari_years=ari, depth=Quantity(depth, "mm"))
        for ari, depth in ((2, 40), (5, 50), (10, 60), (20, 65))
    )
    return replace(review, rainfall=(*direct, context, long), slope_reference="synthetic slope manifest")


def test_batch_six_explicit_held_events() -> None:
    review = batch_review()
    records = screen_events(review)
    assert tuple(record.source_ari_years for record in records) == (2, 5, 10, 20, 50, 100)
    assert all(record.status == "METHOD_NOT_QUALIFIED" and record.flow_m3s is None for record in records)
    assert all(len(record.rainfall_evidence) == 3 for record in records)
    assert records == screen_events(review)
    assert records[4].rainfall_evidence == records[3].rainfall_evidence == records[5].rainfall_evidence
    assert records[0].rainfall_evidence[0].manifest_sha256 == "b" * 64
    assert "synthetic slope manifest" in records[0].evidence_references


def test_geometry_hold_prevents_enrichment() -> None:
    review = replace(batch_review(), geometry_held=True)
    records = screen_events(review)
    for record in records:
        assert "GEOMETRY_HELD" in {f.status for f in record.findings}
        assert not record.rainfall_evidence
        assert not record.rainfall_receipt_hashes
        assert not any(key.startswith("rain_") or key == "area_km2" for key, _ in record.diagnostics)
        assert record.flow_m3s is None


def test_reference_only_depth_not_used() -> None:
    review = example()
    anchor, context, long = review.rainfall
    rainfall = (replace(anchor, qualification_status="reference_only"), context, long)
    record = screen(replace(review, rainfall=rainfall), METHOD, 20)
    assert "RAINFALL_REVIEW" in {f.status for f in record.findings}
    assert "rain_720min_20ari_mm" not in dict(record.diagnostics)


def test_batch_missing_anchor_keeps_rare_events_held() -> None:
    review = batch_review()
    records = screen_events(replace(review, rainfall=tuple(r for r in review.rainfall if r.ari_years != 20)))
    for record in records[3:]:
        assert "RAINFALL_REVIEW" in {f.status for f in record.findings}
        assert "rain_720min_20ari_mm" not in dict(record.diagnostics)
    assert len(records) == 6


@pytest.mark.parametrize(
    "changes",
    [
        {"depth": Quantity(35, "mm")},
        {"provider_version": "different-version"},
        {"sampled_latitude_deg": -32.025},
    ],
)
def test_batch_coherence(changes: dict[str, object]) -> None:
    review = batch_review()
    rain = tuple(replace(r, **changes) if r.duration_min == 720 and r.ari_years == 5 else r for r in review.rainfall)
    records = screen_events(replace(review, rainfall=rain))
    assert all("RAINFALL_COHERENCE_REVIEW" in {f.status for f in record.findings} for record in records)
    assert all(record.flow_m3s is None for record in records)


def test_sampled_node_retained_separately() -> None:
    review = example()
    rain = tuple(replace(r, latitude_deg=-32.001) for r in review.rainfall)
    geometry = {**review.geometry, "latitude_deg": Quantity(-32.001, "degree")}
    record = screen(replace(review, rainfall=rain, geometry=geometry), METHOD, 20)
    assert record.rainfall_evidence[0].latitude_deg == -32.001
    assert record.rainfall_evidence[0].sampled_latitude_deg == -32
    assert record.flow_m3s is None


def trace_object(record_json: str) -> dict[str, object]:
    return cast("dict[str, object]", json.loads(record_json))


def test_trace_is_deterministic_and_exclusive(tmp_path: Path) -> None:
    review = batch_review()
    first = screen_events(review)
    second = screen_events(review)
    assert [r.trace_json() for r in first] == [r.trace_json() for r in second]
    assert len({r.trace_sha256 for r in first}) == 6
    trace = first[0]
    path = tmp_path / "held.json"
    assert trace.write_trace(path) == trace.trace_sha256 == hashlib.sha256(path.read_bytes()).hexdigest()
    with pytest.raises(FileExistsError):
        trace.write_trace(path)
    payload = trace_object(trace.trace_json())
    assert payload["schema"] == "wheatbelt-screening-trace-v1"
    assert payload["result"] == trace.comparison_row()


def test_alias_trace_retains_declared_clearing_and_geometry() -> None:
    review = example()
    alternate = replace(
        review,
        geometry={**review.geometry, "area_km2": Quantity(100, "km2")},
        clearing=(Quantity(80, "percent"), *review.clearing[1:]),
    )
    result = screen(alternate, METHOD, 20)
    canonical = screen(review, METHOD, 20)
    assert result.diagnostics == canonical.diagnostics
    assert result.findings == canonical.findings
    assert result.flow_m3s is None
    declared = cast("dict[str, object]", json.loads(result.input_snapshot_json))
    geometry = cast("dict[str, object]", declared["geometry"])
    assert geometry["area_km2"] == {"value": 100, "unit": "km2", "effective": {"value": 100, "unit": "km²"}}
    clearing = cast("list[object]", declared["clearing_agricultural_other_unknown"])
    assert clearing[0] == {"value": 80, "unit": "percent", "effective": {"value": 80, "unit": "%"}}


def test_trace_rejected_inputs_and_no_geometry_enrichment() -> None:
    review = example()
    rain, context, long = review.rainfall
    rejected = replace(rain, qualification_status="reference_only", depth=Quantity(float("nan"), "mm"))
    record = screen(replace(review, rainfall=(rejected, context, long)), METHOD, 20)
    payload = trace_object(record.trace_json())
    inputs = cast("dict[str, object]", payload["declared_inputs"])
    rows = cast("list[dict[str, object]]", inputs["rainfall"])
    assert rows[0]["qualification_status"] == "reference_only"
    assert rows[0]["depth"] == {"value": {"nonfinite_float": "nan"}, "unit": "mm"}
    assert len(record.rainfall_evidence) == 2
    held = screen(replace(review, geometry_held=True), METHOD, 20)
    held_inputs = cast("dict[str, object]", trace_object(held.trace_json())["declared_inputs"])
    assert held_inputs["geometry"] == {}
    assert held_inputs["rainfall"] == []
    assert held.flow_m3s is None


def test_trace_binds_physical_review_and_batch_findings() -> None:
    review = batch_review()
    first = screen_events(review)[0]
    other = screen_events(replace(review, physical_reference="another review"))[0]
    assert first.trace_sha256 != other.trace_sha256
    rain = tuple(replace(r, provider_version="other") if r.ari_years == 5 else r for r in review.rainfall)
    record = screen_events(replace(review, rainfall=rain))[0]
    assert "RAINFALL_COHERENCE_REVIEW" in record.trace_json()
    assert record.flow_m3s is None
