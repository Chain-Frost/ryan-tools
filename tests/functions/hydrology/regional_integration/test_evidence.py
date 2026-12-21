"""Calibration-basis refusal and source binding checks."""

import hashlib
import json
from math import log
from pathlib import Path
from typing import Any

import pytest

from ryan_library.functions.hydrology.regional_integration.evidence import check_historical_ifd


def source_manifest(tmp_path: Path) -> tuple[Path, Path, dict[str, Any], dict[str, str]]:
    raw = tmp_path / "archived.txt"
    raw.write_bytes(b"synthetic historical curve fixture")
    manifest = tmp_path / "rainfall.json"
    body: dict[str, Any] = {
        "schema": "arr1987-fixed-curve-v1",
        "product": "ARR1987",
        "frequency_kind": "ARI_year",
        "spatial_basis": "point",
        "climate_adjusted": False,
        "arf_adjusted": False,
        "reference_only": False,
        "status": "input_checks_passed_not_engineering_approved",
        "receipt": {
            "dataset": "ARR1987_polynomial",
            "source_key": "BoM ARR87 coefficients",
            "data_version": "ARR1987",
            "units": "ln(mm/h) coefficients A-G; ln(hours)",
            "location_verified": True,
            "raw_sha256": hashlib.sha256(raw.read_bytes()).hexdigest(),
        },
        "requested": {"latitude": -25.0, "longitude": 120.0, "crs": "EPSG:4326", "role": "centroid"},
        "curves": [{"ari_year": 50, "coefficients": [log(10), 0, 0, 0, 0, 0, 0]}],
        "records": [
            {"event": {"frequency_kind": "ARI_year", "frequency": 50, "duration_min": 720}, "depth_mm": 120},
            {"event": {"frequency_kind": "ARI_year", "frequency": 50, "duration_min": 1440}, "depth_mm": 240},
        ],
    }
    manifest.write_text(json.dumps(body), encoding="utf-8")
    catchment = {
        "coordinate_crs": "EPSG:4326",
        "centroid_lat_deg": "-25",
        "centroid_lon_deg": "120",
        "rain_12h_50ari_mm": "120",
        "rain_24h_50ari_mm": "240",
    }
    return manifest, raw, body, catchment


def test_historical_curve_values_and_raw_binding(tmp_path: Path) -> None:
    manifest, raw, _, catchment = source_manifest(tmp_path)
    check_historical_ifd(manifest, raw, catchment)
    catchment["rain_12h_50ari_mm"] = "130"
    with pytest.raises(ValueError, match="rainfall depth differs"):
        check_historical_ifd(manifest, raw, catchment)
    raw.write_bytes(b"changed")
    with pytest.raises(ValueError, match="hash mismatch"):
        check_historical_ifd(manifest, raw, catchment)


@pytest.mark.parametrize(
    ("field", "value"),
    [("product", "BoM2016"), ("climate_adjusted", True), ("arf_adjusted", True), ("reference_only", True)],
)
def test_refuse_substituted_or_adjusted_legacy_rainfall(tmp_path: Path, field: str, value: object) -> None:
    manifest, raw, body, catchment = source_manifest(tmp_path)
    body[field] = value
    manifest.write_text(json.dumps(body), encoding="utf-8")
    with pytest.raises(ValueError, match="Historical ARR1987 point IFD required"):
        check_historical_ifd(manifest, raw, catchment)
