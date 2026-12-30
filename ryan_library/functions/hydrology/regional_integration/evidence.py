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
    """Require a dictionary in a historical evidence record.

    Parameters
    ----------
    value : object
        Decoded evidence field.

    Returns
    -------
    dict
        Original dictionary without coercion.
    """
    if not isinstance(value, dict):
        msg = "Expected historical evidence object"
        raise ValueError(msg)
    return cast(dict[str, object], value)


def objects(value: object) -> list[dict[str, object]]:
    """Require a nonempty list of evidence objects.

    Parameters
    ----------
    value : object
        Decoded records or curve definitions.

    Returns
    -------
    list of dict
        Validated objects in their original order.
    """
    if not isinstance(value, list) or not value:
        msg = "Missing historical evidence rows"
        raise ValueError(msg)
    return [mapping(row) for row in cast(list[object], value)]


def number(value: object) -> float:
    """Read finite numerical evidence without coercing strings or booleans.

    Parameters
    ----------
    value : object
        Built-in integer or float in the field units.

    Returns
    -------
    float
        Value in unchanged units.

    Examples
    --------
    >>> from ryan_library.functions.hydrology.regional_integration.evidence import number
    >>> number(True)
    Traceback (most recent call last):
        ...
    ValueError: Expected numerical evidence
    """
    if type(value) not in (int, float):
        msg = "Expected numerical evidence"
        raise ValueError(msg)
    result = float(cast(int | float, value))
    if not isfinite(result):
        msg = "Expected finite evidence"
        raise ValueError(msg)
    return result


def check_geometry(manifest: Path, review: Path, catchments: Path, stage: Path) -> None:
    """Replay the reviewed geometry export and compare non-rainfall fields.

    Parameters
    ----------
    manifest : Path
        Sealed catchment-characterisation manifest.json.
    review : Path
        Review decisions used to reproduce the handoff, including held catchments.
    catchments : Path
        Handoff CSV to check by catchment ID. Mean annual rainfall, design depths and
        rainfall source are checked separately.
    stage : Path
        Existing writable directory for the temporary replay.

    Raises
    ------
    ValueError
        If catchment coverage or a compared field differs from the replay.
    """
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
    """Replay historical ARR1987 rainfall curves at a reviewed centroid.

    Parameters
    ----------
    manifest : Path
        Fixed or continuous curve manifest with a source receipt and evaluated events.
    raw : Path
        Archived coefficient file whose bytes must match the recorded digest.
    catchment : dict
        Reviewed fields including centroid coordinates in degrees, CRS and any 12 h or
        24 h depths in mm at the 50-year ARI.

    Raises
    ------
    ValueError
        If provenance, location, event identity or rainfall depth is inconsistent.

    Notes
    -----
    Convert fixed durations from minutes to hours before multiplying intensity
    in mm/h by duration. Compare event depths at relative tolerance 1e-12 and
    supplied catchment depths at 1e-9. Replay cannot establish the accuracy of
    the coefficient transcription, receipt currency or physical applicability.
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
