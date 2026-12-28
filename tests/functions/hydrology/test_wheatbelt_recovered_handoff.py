"""Portable cross-component replay; synthetic data, actual APIs, no native GIS or design approval."""

import csv
import hashlib
import json
import os
from collections.abc import Callable
from dataclasses import replace
from datetime import date
from importlib import import_module
from importlib.util import find_spec
from math import log
from pathlib import Path
from types import ModuleType
from typing import Protocol, cast

import pytest

from ryan_library.functions.hydrology.wheatbelt_screening import (
    ARIS,
    Quantity,
    Rainfall,
    Review,
    required_rainfall_events,
    screen_events,
)

GEOMETRY_MODULE = "ryan_library.functions.hydrology.catchment_characterisation"
RAIN_MODULE = "ryan_library.functions.hydrology.rainfall_inputs"
LEGACY_MODULE = f"{RAIN_MODULE}.legacy_arr87"
AS_OF = date(2026, 12, 9)
RECORD_FIELDS = (
    "catchment_id",
    "area_m2",
    "centroid_lat_deg",
    "centroid_lon_deg",
    "outlet_lat_deg",
    "outlet_lon_deg",
    "length_m",
    "eas_m_per_m",
    "qa_status",
    "warnings",
    "profile_file",
)
REVIEW_FIELDS = (
    "catchment_id",
    "manifest_sha256",
    "reviewer",
    "review_evidence",
    "region",
    "region_evidence",
)


def modules() -> tuple[ModuleType, ModuleType, ModuleType]:
    """Skip only genuinely absent branches; import/API defects must fail."""
    missing = [name for name in (GEOMETRY_MODULE, RAIN_MODULE) if find_spec(name) is None]
    if missing:
        reason = "Recovered modules absent: " + ", ".join(missing)
        if os.environ.get("WHEATBELT_REQUIRE_RECOVERED") == "1":
            pytest.fail(reason)
        pytest.skip(reason)
    return import_module(GEOMETRY_MODULE), import_module(RAIN_MODULE), import_module(LEGACY_MODULE)


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def table(path: Path, fields: tuple[str, ...], rows: list[dict[str, str]]) -> None:
    with path.open("x", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def geometry_fixture(tmp_path: Path) -> tuple[Path, Path]:
    run = tmp_path / "geometry"
    run.mkdir()
    (run / "terrain").mkdir()
    for name in (
        "catchments.gpkg",
        "directions.tif",
        "accumulation.tif",
        "conditioned.tif",
        "terrain/analysis_dem.tif",
        "terrain/terrain_source_index.tif",
    ):
        (run / name).write_bytes(b"Inert synthetic file-contract fixture, not GIS evidence")
    rows: list[dict[str, str]] = []
    for key in ("reviewed", "held"):
        rows.append(
            {
                "catchment_id": key,
                "area_m2": "100000000",
                "centroid_lat_deg": "-32.001",
                "centroid_lon_deg": "117",
                "outlet_lat_deg": "-32.1",
                "outlet_lon_deg": "117.1",
                "length_m": "15000",
                "eas_m_per_m": "0.004",
                "qa_status": "REVIEW_REQUIRED",
                "warnings": "SYNTHETIC ONLY",
                "profile_file": f"profile-{key}.csv",
            }
        )
        table(
            run / f"profile-{key}.csv",
            ("distance_m", "elevation_m"),
            [{"distance_m": "0", "elevation_m": "100"}, {"distance_m": "15000", "elevation_m": "160"}],
        )
    table(run / "characteristics.csv", RECORD_FIELDS, rows)
    manifest = run / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "schema": "issue7-catchment-run-v1",
                "routing": "synthetic_precomputed",
                "synthetic_data": True,
                "files": {p.relative_to(run).as_posix(): digest(p) for p in sorted(run.rglob("*")) if p.is_file()},
            }
        ),
        encoding="utf-8",
    )
    review = tmp_path / "review.csv"
    table(
        review,
        REVIEW_FIELDS,
        [
            {
                "catchment_id": "reviewed",
                "manifest_sha256": digest(manifest),
                "reviewer": "Synthetic fixture reviewer",
                "review_evidence": "Inert fixture only, not engineering acceptance",
                "region": "other",
                "region_evidence": "Synthetic only",
            }
        ],
    )
    return run, review


def read_rows(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def mapped(row: dict[str, str]) -> Review:
    """Test-local mapping of the actual export, not a competing production adapter."""
    held = "ENGINEERING HOLD;" in row["geometry_source"]
    fields = (
        ("area_km2", "area_km2", "km²"),
        ("mainstream_length_km", "mainstream_length_km", "km"),
        ("eas_m_per_km", "eas_m_per_km", "m/km"),
        ("latitude_deg", "centroid_lat_deg", "degree"),
        ("longitude_deg", "centroid_lon_deg", "degree"),
    )
    geometry = {name: Quantity(float(row[column]), unit) for name, column, unit in fields if not held}
    if held:
        assert all(not row[column] for _, column, _ in fields)
        assert not row["region"]
        assert "ENGINEERING HOLD;" in row["slope_source"]
    else:
        assert row["region"] == "other"
        assert row["coordinate_crs"] == "EPSG:4326"
    return Review(
        catchment_id=row["catchment_id"],
        geometry=geometry,
        geometry_reference=row["geometry_source"],
        slope_method=row["slope_method"],
        datum=row["coordinate_crs"],
        region="reviewed_wheatbelt",
        soil="reviewed_loam",
        clearing=(Quantity(80, "%"), Quantity(20, "%"), Quantity(0, "%")),
        history="reviewed_comparable",
        storage="reviewed_representative",
        physical_reference="Synthetic separate physical review; no geographic inference",
        geometry_held=held,
        slope_reference=row["slope_source"],
    )


class HistoricalResult(Protocol):
    def write_manifest(self, path: Path) -> str: ...


def rainfall_fixture(
    tmp_path: Path, rain: ModuleType, legacy: ModuleType
) -> tuple[Path, Callable[[], HistoricalResult]]:
    path = tmp_path / "coefficients.txt"
    # Independent synthetic depth oracle: 40/50/60/65/80 mm at 12h; 100 mm at 24h for 50 ARI.
    depths = ((2, 40), (5, 50), (10, 60), (20, 65), (50, 80))
    exponent = log(100 / 80) / log(2) - 1
    constants = tuple(
        (ari, (log(depth / 12) - power * log(12), power, 0.0, 0.0, 0.0, 0.0, 0.0))
        for ari, depth in depths
        for power in (exponent if ari == 50 else 0.0,)
    )
    path.write_text(json.dumps(constants), encoding="utf-8")
    location = cast("Callable[..., object]", rain.Location)
    make_receipt = cast("Callable[..., object]", rain.Receipt)
    make_curve = cast("Callable[..., object]", legacy.ARR87Curve)
    make_event = cast("Callable[..., object]", legacy.ARR87ContinuousEvent)
    qualify = cast("Callable[..., HistoricalResult]", legacy.qualify_arr87_continuous_curves)
    receipt = make_receipt(
        "ARR1987_polynomial",
        "BoM ARR87 coefficients",
        "ARR1987",
        "synthetic-v1",
        "https://www.bom.gov.au/water/designRainfalls/ifd-arr87/howtoIFDTool.shtml",
        "Synthetic numerical fixture, not archived rainfall",
        location(-32, 117, "EPSG:4326", "point"),
        AS_OF,
        AS_OF,
        digest(path),
        "synthetic test",
        ("Synthetic coefficients, node and request; no provider source claim",),
        "ln(mm/h) coefficients A-G; ln(hours)",
        True,
    )
    requested = location(-32.001, 117, "EPSG:4326", "centroid")
    events = sorted({event for ari in ARIS for event in required_rainfall_events(ari)})

    def evaluate() -> HistoricalResult:
        return qualify(
            tuple(make_curve(ari, c) for ari, c in constants),
            receipt,
            path,
            requested=requested,
            events=tuple(
                make_event(duration / 60, ari, "Synthetic Wheatbelt fixed-duration replay") for duration, ari in events
            ),
            required_provider_version="synthetic-v1",
            as_of=AS_OF,
            max_age_days=0,
        )

    return path, evaluate


def mapped_rainfall(manifest: Path, expected_digest: str) -> tuple[Rainfall, ...]:
    """Test-local mapping of the actual producer manifest; no source authentication claim."""
    assert digest(manifest) == expected_digest
    payload = cast("dict[str, object]", json.loads(manifest.read_text(encoding="utf-8")))
    requested = cast("dict[str, object]", payload["requested"])
    receipt = cast("dict[str, object]", payload["receipt"])
    node = cast("dict[str, object]", receipt["location"])
    rows = cast("list[dict[str, object]]", payload["records"])
    assert payload["schema"] == "arr1987-continuous-curve-v1"
    assert payload["frequency_kind"] == "ARI_year"
    assert payload["product"] == "ARR1987"
    assert payload["spatial_basis"] == "point"
    assert payload["climate_adjusted"] is False
    assert payload["arf_adjusted"] is False
    assert payload["reference_only"] is False
    assert requested["role"] == "centroid"
    assert node["role"] == "point"
    assert receipt["dataset"] == "ARR1987_polynomial"
    assert receipt["data_version"] == "ARR1987"
    assert requested["crs"] == node["crs"]
    result: list[Rainfall] = []
    for row in rows:
        event = cast("dict[str, object]", row["event"])
        duration = cast("float", row["duration_min"])
        assert duration in (720, 1440)
        result.append(
            Rainfall(
                depth=Quantity(row["depth_mm"], "mm"),
                edition=cast("str", payload["product"]),
                duration_min=int(duration),
                ari_years=cast("int", event["ari_year"]),
                probability_kind=cast("str", payload["frequency_kind"]),
                spatial_basis="centroid_point",
                adjustment="baseline",
                latitude_deg=cast("float", requested["latitude"]),
                longitude_deg=cast("float", requested["longitude"]),
                datum=cast("str", requested["crs"]),
                grid_reference="Synthetic manifest sampled node",
                receipt_sha256=cast("str", receipt["raw_sha256"]),
                review_reference="Synthetic portable replay only",
                qualification_status=cast("str", payload["status"]),
                provider_version=cast("str", receipt["provider_version"]),
                sampled_latitude_deg=cast("float", node["latitude"]),
                sampled_longitude_deg=cast("float", node["longitude"]),
                sampled_datum=cast("str", node["crs"]),
                manifest_sha256=expected_digest,
            )
        )
    return tuple(result)


def test_recovered_portable_handoff(tmp_path: Path) -> None:
    geometry, rain, legacy = modules()
    export = cast("Callable[..., int]", geometry.export_reviewed)
    run, review = geometry_fixture(tmp_path)
    output = tmp_path / "reviewed.csv"
    assert export(run, review, output, allow_synthetic=True, include_held=True) == 2
    first, held = map(mapped, read_rows(output))
    assert first.catchment_id == "reviewed"
    assert not first.geometry_held
    assert held.catchment_id == "held"
    assert held.geometry_held
    raw_path, evaluate = rainfall_fixture(tmp_path, rain, legacy)
    manifest = tmp_path / "rainfall.json"
    rainfall = mapped_rainfall(manifest, evaluate().write_manifest(manifest))
    assert len(rainfall) == 6
    expected = {(720, 2): 40, (720, 5): 50, (720, 10): 60, (720, 20): 65, (720, 50): 80, (1440, 50): 100}
    for item in rainfall:
        assert item.depth.value == pytest.approx(expected[(item.duration_min, item.ari_years)], rel=1e-12)
        assert item.receipt_sha256 == digest(raw_path)
        assert item.manifest_sha256 == digest(manifest)
        assert item.latitude_deg == -32.001
        assert item.sampled_latitude_deg == -32
    records = screen_events(replace(first, rainfall=rainfall))
    assert tuple(r.source_ari_years for r in records) == ARIS
    for ari, result in zip(ARIS, records, strict=True):
        values = dict(result.diagnostics)
        assert values["area_km2"] == 100
        assert values["mainstream_length_km"] == 15
        assert values["eas_m_per_km"] == 4
        assert values["area_sqrt_eas"] == 200
        assert values["shape_l2_over_a"] == pytest.approx(2.25)
        assert values[f"rain_720min_{min(ari, 20)}ari_mm"] == pytest.approx(expected[(720, min(ari, 20))])
        assert values["rain_720min_50ari_mm"] == pytest.approx(80)
        assert values["rain_1440min_50ari_mm"] == pytest.approx(100)
        expected_findings = {"METHOD_NOT_QUALIFIED", "GROWTH_HELD"} if ari >= 50 else {"METHOD_NOT_QUALIFIED"}
        assert {f.status for f in result.findings} == expected_findings
        assert result.flow_m3s is None
        assert result.comparison_row()["aep_percent"] is None
        assert result.write_trace(tmp_path / f"{ari}.json") == result.trace_sha256
    # Deliberately attempt to enrich the held ID; its geometry/rainfall must still stay blank.
    blocked = screen_events(replace(held, geometry=first.geometry, rainfall=rainfall))
    assert len(blocked) == 6
    for item in blocked:
        assert not item.rainfall_evidence
        assert item.flow_m3s is None
        assert "area_km2" not in dict(item.diagnostics)
        assert "GEOMETRY_HELD" in {f.status for f in item.findings}


def test_recovered_sources_reject_tampering(tmp_path: Path) -> None:
    geometry, rain, legacy = modules()
    export = cast("Callable[..., int]", geometry.export_reviewed)
    run, review = geometry_fixture(tmp_path)
    (run / "profile-reviewed.csv").write_text("tampered", encoding="utf-8")
    output = tmp_path / "blocked.csv"
    with pytest.raises(ValueError, match="changed run artefact"):
        export(run, review, output, allow_synthetic=True, include_held=True)
    assert not output.exists()
    path, evaluate = rainfall_fixture(tmp_path, rain, legacy)
    manifest = tmp_path / "rainfall.json"
    manifest_digest = evaluate().write_manifest(manifest)
    manifest.write_text("tampered", encoding="utf-8")
    with pytest.raises(AssertionError):
        mapped_rainfall(manifest, manifest_digest)
    path.write_text("tampered", encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256"):
        evaluate()


def test_parent_admits_actual_held_traces(tmp_path: Path) -> None:
    geometry, rain, legacy = modules()
    parent_name = "ryan_library.orchestrators.hydrology.regional_hydrology_workflow"
    if find_spec(parent_name) is None:
        if os.environ.get("WHEATBELT_REQUIRE_RECOVERED") == "1":
            pytest.fail("Parent integration module absent")
        pytest.skip("Parent integration module absent")
    parent = import_module(parent_name)
    export = cast("Callable[..., int]", geometry.export_reviewed)
    load = cast("Callable[[Path], object]", parent.load_config)
    holds_for = cast("Callable[[Path], dict[str, str]]", parent.geometry_holds)
    admit = cast("Callable[..., tuple[list[dict[str, object]], list[bytes]]]", parent.load_screening)
    run, review = geometry_fixture(tmp_path)
    handoff = tmp_path / "reviewed.csv"
    assert export(run, review, handoff, allow_synthetic=True, include_held=True) == 2
    first, held = map(mapped, read_rows(handoff))
    _, evaluate = rainfall_fixture(tmp_path, rain, legacy)
    manifest = tmp_path / "rainfall.json"
    rainfall = mapped_rainfall(manifest, evaluate().write_manifest(manifest))
    records = screen_events(replace(first, rainfall=rainfall)) + screen_events(
        replace(held, geometry=first.geometry, rainfall=rainfall)
    )
    paths = [tmp_path / f"trace-{i}.json" for i in range(len(records))]
    for record, path in zip(records, paths, strict=True):
        assert record.write_trace(path) == record.trace_sha256

    def config_for(trace_paths: list[Path]) -> object:
        config = tmp_path / "project.json"
        config.write_text(
            json.dumps(
                {
                    "schema": "regional-project-v1",
                    "project_id": "wheatbelt-synthetic",
                    "output_dir": "unused-output",
                    "reviewed_catchments": {
                        "path": handoff.name,
                        "sha256": digest(handoff),
                        "review_evidence": "Synthetic geometry contract",
                    },
                    "reviewed_rffe": None,
                    "rffp_comparison": False,
                    "requested_method_families": ["pilbara", "rffe", "wheatbelt"],
                    "screening_traces": [
                        {"path": path.name, "sha256": digest(path), "review_evidence": "Synthetic held trace"}
                        for path in trace_paths
                    ],
                }
            ),
            encoding="utf-8",
        )
        return load(config)

    holds = holds_for(handoff)
    assert set(holds) == {"held"}
    normalized, snapshots = admit(config_for(paths), holds)
    assert len(normalized) == len(snapshots) == 12
    for original, item, snapshot in zip(records, normalized, snapshots, strict=True):
        assert item["catchment_id"] == original.catchment_id
        assert item["method_id"] == "FLAVELL_WHEATBELT_2012"
        assert item["source_event_kind"] == "partial_series_ari_years"
        assert item["source_event_value"] == original.source_ari_years
        assert item["status"] == "METHOD_NOT_QUALIFIED"
        assert item["annual_aep_percent"] is None
        assert item["peak_flow_m3s"] is None
        assert item["lower_m3s"] is None
        assert item["upper_m3s"] is None
        assert item["geometry_hold"] == holds.get(original.catchment_id)
        assert item["source_trace_sha256"] == original.trace_sha256 == hashlib.sha256(snapshot).hexdigest()
    # Byte tamper after config pinning, duplicate event with a separate path, and rehashed false flow.
    pinned = config_for(paths)
    original_bytes = paths[0].read_bytes()
    paths[0].write_bytes(original_bytes + b" ")
    with pytest.raises(ValueError, match="hash mismatch"):
        admit(pinned, holds)
    paths[0].write_bytes(original_bytes)
    duplicate = tmp_path / "duplicate.json"
    duplicate.write_bytes(original_bytes)
    with pytest.raises(ValueError, match="Duplicate held screening event"):
        admit(config_for([paths[0], duplicate]), holds)
    payload = cast("dict[str, object]", json.loads(original_bytes))
    row = cast("dict[str, object]", payload["result"])
    row["flow_m3s"] = 1
    invalid = tmp_path / "false-flow.json"
    invalid.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError, match="must remain held"):
        admit(config_for([invalid]), holds)
