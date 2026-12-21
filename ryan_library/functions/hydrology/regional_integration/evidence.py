"""Bind existing component handoffs without creating a second calculation engine."""

import hashlib
import json
from math import isclose, isfinite
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import cast

from ..catchment_characterisation import HANDOFF_FIELDS, export_reviewed, index_rows, read_table
from ..rainfall_inputs.legacy_arr87 import ARR87Curve


def mapping(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        msg = "Expected historical evidence object"
        raise ValueError(msg)
    return cast(dict[str, object], value)


def objects(value: object) -> list[dict[str, object]]:
    if not isinstance(value, list) or not value:
        msg = "Missing historical evidence rows"
        raise ValueError(msg)
    return [mapping(row) for row in cast(list[object], value)]


def number(value: object) -> float:
    if type(value) not in (int, float):
        msg = "Expected numerical evidence"
        raise ValueError(msg)
    result = float(cast(int | float, value))
    if not isfinite(result):
        msg = "Expected finite evidence"
        raise ValueError(msg)
    return result


def check_geometry(manifest: Path, review: Path, catchments: Path, stage: Path) -> None:
    """Replay the existing geometry exporter and bind every non-rainfall handoff field."""
    if manifest.name != "manifest.json":
        msg = "Expected sealed catchment-characterisation manifest.json"
        raise ValueError(msg)
    with TemporaryDirectory(prefix="geometry-check-", dir=stage) as temporary:
        output = Path(temporary) / "reviewed.csv"
        export_reviewed(manifest.parent, review, output, include_held=True)
        expected = index_rows(read_table(output, HANDOFF_FIELDS))
        provided = index_rows(read_table(catchments, HANDOFF_FIELDS))
        if expected.keys() != provided.keys():
            msg = "Geometry handoff catchment coverage mismatch"
            raise ValueError(msg)
        fields = set(HANDOFF_FIELDS) - {"mar_mm", "rain_12h_50ari_mm", "rain_24h_50ari_mm", "rainfall_source"}
        for cid, row in expected.items():
            if any(row[field] != provided[cid][field] for field in fields):
                msg = f"Geometry handoff mismatch: {cid}"
                raise ValueError(msg)


def check_historical_ifd(manifest: Path, raw: Path, catchment: dict[str, str]) -> None:  # noqa: C901 - retain the benchmarked validation and calculation order
    """Replay fixed/continuous archived curve values; never accept a modern IFD as legacy evidence.

    The original coefficient transcription, receipt currency and physical applicability
    remain independent review responsibilities. This check binds the provided bytes,
    point location and evaluated events, not the truth of the source attestation.
    """
    data = mapping(json.loads(manifest.read_bytes()))
    schema = data.get("schema")
    if (
        schema not in ("arr1987-fixed-curve-v1", "arr1987-continuous-curve-v1")
        or data.get("product") != "ARR1987"
        or data.get("frequency_kind") != "ARI_year"
        or data.get("spatial_basis") != "point"
        or data.get("climate_adjusted") is not False
        or data.get("arf_adjusted") is not False
        or data.get("reference_only") is not False
        or data.get("status") != "input_checks_passed_not_engineering_approved"
    ):
        msg = "Historical ARR1987 point IFD required; no modern, adjusted or reference-only substitution"
        raise ValueError(msg)
    receipt = mapping(data.get("receipt"))
    raw_bytes = raw.read_bytes()
    if (
        receipt.get("dataset") != "ARR1987_polynomial"
        or receipt.get("source_key") != "BoM ARR87 coefficients"
        or receipt.get("data_version") != "ARR1987"
        or receipt.get("units") != "ln(mm/h) coefficients A-G; ln(hours)"
        or receipt.get("location_verified") is not True
        or not raw_bytes
        or receipt.get("raw_sha256") != hashlib.sha256(raw_bytes).hexdigest()
    ):
        msg = "Historical rainfall receipt or raw hash mismatch"
        raise ValueError(msg)
    requested = mapping(data.get("requested"))
    if (
        requested.get("role") != "centroid"
        or requested.get("crs") != catchment["coordinate_crs"]
        or requested.get("geometry_sha256") is not None
        or number(requested.get("latitude")) != float(catchment["centroid_lat_deg"])
        or number(requested.get("longitude")) != float(catchment["centroid_lon_deg"])
    ):
        msg = "Historical rainfall location does not match reviewed catchment centroid"
        raise ValueError(msg)
    curves: dict[int, ARR87Curve] = {}
    for row in objects(data.get("curves")):
        ari = row.get("ari_year")
        coefficients = row.get("coefficients")
        if not isinstance(ari, int) or isinstance(ari, bool) or not isinstance(coefficients, list) or ari in curves:
            msg = "Invalid or duplicate archived curve"
            raise ValueError(msg)
        curves[ari] = ARR87Curve(ari, tuple(number(c) for c in cast(list[object], coefficients)))
    available: dict[tuple[float, float], float] = {}
    for row in objects(data.get("records")):
        event = mapping(row.get("event"))
        if schema == "arr1987-fixed-curve-v1":
            if event.get("frequency_kind") != "ARI_year":
                msg = "Historical frequency must be source ARI"
                raise ValueError(msg)
            ari_value = number(event.get("frequency"))
            duration = number(event.get("duration_min")) / 60
        else:
            ari_value = number(event.get("ari_year"))
            duration = number(event.get("duration_hours"))
        if not ari_value.is_integer() or int(ari_value) not in curves:
            msg = "Missing exact historical ARI curve"
            raise ValueError(msg)
        key = (duration, ari_value)
        depth = number(row.get("depth_mm"))
        expected = curves[int(ari_value)].intensity_at_hours(duration) * duration
        if key in available or not isclose(depth, expected, rel_tol=1e-12):
            msg = "Duplicate or inconsistent historical rainfall event"
            raise ValueError(msg)
        available[key] = depth
    for hours, name in ((12, "rain_12h_50ari_mm"), (24, "rain_24h_50ari_mm")):
        if catchment[name] and (
            (hours, 50) not in available or not isclose(float(catchment[name]), available[(hours, 50)], rel_tol=1e-9)
        ):
            msg = "Reviewed rainfall depth differs from historical source event"
            raise ValueError(msg)
