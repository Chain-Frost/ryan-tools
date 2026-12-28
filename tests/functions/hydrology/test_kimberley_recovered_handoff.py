"""Portable cross-component replay; synthetic data, actual APIs, no native GIS or design approval."""

import csv
import hashlib
import json
import os
from collections.abc import Callable
from datetime import date
from importlib import import_module
from importlib.util import find_spec
from math import log
from pathlib import Path
from types import ModuleType
from typing import cast

import pytest

from ryan_library.functions.hydrology.kimberley_screening import (
    AREA,
    ARIS,
    MAXIMUM,
    METHODS,
    SLOPE,
    HistoricalCurveResult,
    Review,
    rainfall_from_curve_result,
    review_from_geometry_row,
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
        if os.environ.get("KIMBERLEY_REQUIRE_RECOVERED") == "1":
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
                "area_m2": "1000000000",
                "centroid_lat_deg": "-16.001",
                "centroid_lon_deg": "127",
                "outlet_lat_deg": "-16.1",
                "outlet_lon_deg": "127.1",
                "length_m": "60000",
                "eas_m_per_m": "0.004",
                "qa_status": "REVIEW_REQUIRED",
                "warnings": "SYNTHETIC ONLY",
                "profile_file": f"profile-{key}.csv",
            }
        )
        table(
            run / f"profile-{key}.csv",
            ("distance_m", "elevation_m"),
            [{"distance_m": "0", "elevation_m": "100"}, {"distance_m": "60000", "elevation_m": "340"}],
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
    return review_from_geometry_row(
        row,
        region="central_kimberley",
        region_reference="Synthetic separate region review",
        physical_class="rugged_inland",
        physical_reference="Synthetic separate physical review",
    )


def rainfall_fixture(
    tmp_path: Path, rain: ModuleType, legacy: ModuleType
) -> tuple[Path, Callable[[], HistoricalCurveResult]]:
    path = tmp_path / "coefficients.txt"
    # Independent oracle: synthetic constant 2..7 mm/h at every duration.
    constants = tuple((ari, (log(i + 2), 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)) for i, ari in enumerate(ARIS))
    path.write_text(json.dumps(constants), encoding="utf-8")
    location = cast("Callable[..., object]", rain.Location)
    make_receipt = cast("Callable[..., object]", rain.Receipt)
    make_curve = cast("Callable[..., object]", legacy.ARR87Curve)
    make_event = cast("Callable[..., object]", legacy.ARR87ContinuousEvent)
    qualify = cast("Callable[..., HistoricalCurveResult]", legacy.qualify_arr87_continuous_curves)
    receipt = make_receipt(
        "ARR1987_polynomial",
        "BoM ARR87 coefficients",
        "ARR1987",
        "synthetic-v1",
        "https://www.bom.gov.au/water/designRainfalls/ifd-arr87/howtoIFDTool.shtml",
        "Synthetic numerical fixture, not archived rainfall",
        location(-16, 127, "EPSG:4326", "point"),
        AS_OF,
        AS_OF,
        digest(path),
        "synthetic test",
        ("Synthetic coefficients, node and request; no provider source claim",),
        "ln(mm/h) coefficients A-G; ln(hours)",
        True,
    )
    requested = location(-16.001, 127, "EPSG:4326", "centroid")

    def evaluate() -> HistoricalCurveResult:
        return qualify(
            tuple(make_curve(ari, c) for ari, c in constants),
            receipt,
            path,
            requested=requested,
            events=tuple(make_event(24.0, ari, "Synthetic Flavell R24 replay") for ari in ARIS),
            required_provider_version="synthetic-v1",
            as_of=AS_OF,
            max_age_days=0,
        )

    return path, evaluate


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
    rainfall = rainfall_from_curve_result(evaluate(), manifest, review_reference="Synthetic replay")
    assert len(rainfall) == 6
    assert [item.ari_years for item in rainfall] == list(ARIS)
    assert all(item.receipt_sha256 == digest(raw_path) for item in rainfall)
    assert all(item.manifest_sha256 == digest(manifest) for item in rainfall)
    assert all(item.latitude_deg == -16.001 and item.sampled_latitude_deg == -16 for item in rainfall)
    records = screen_events(first, rainfall)
    assert [(r.source_ari_years, r.method) for r in records] == [(ari, method) for ari in ARIS for method in METHODS]
    assert len(records) == 18
    for i, ari in enumerate(ARIS):
        for method in (AREA, SLOPE, MAXIMUM):
            result = next(r for r in records if r.source_ari_years == ari and r.method == method)
            values = dict(result.diagnostics)
            assert values["area_km2"] == 1000
            assert values["mainstream_length_km"] == 60
            assert values["eas_m_per_km"] == 4
            assert values["area_sqrt_eas"] == 2000
            assert values["shape_l2_over_a"] == pytest.approx(3.6)
            if method == SLOPE and ari in (2, 5):
                assert "declared_rainfall_depth_mm" not in values
            else:
                assert values["declared_rainfall_depth_mm"] == pytest.approx(24 * (i + 2), rel=1e-12)
            assert result.status == "METHOD_NOT_QUALIFIED"
            assert result.flow_m3s is None
            assert result.comparison_row()["aep_percent"] is None
            assert result.write_trace(tmp_path / f"{ari}-{method}.json") == result.trace_sha256
    blocked = screen_events(held, rainfall)
    assert len(blocked) == 18
    assert all(not item.diagnostics and item.flow_m3s is None for item in blocked)
    assert all("GEOMETRY_HELD" in {finding.status for finding in item.findings} for item in blocked)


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
    path.write_text("tampered", encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256"):
        evaluate()
