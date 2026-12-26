"""Offline review workflow and explicit Ryan Tools interchange."""

import csv
import hashlib
import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from itertools import pairwise
from math import isfinite
from pathlib import Path

from ...functions.csv_safety import safe_cell as _safe_cell
from ...functions.csv_safety import write_safe_csv
from ...functions.file_publication import staged_new_output
from ...functions.file_verification import sha256_file as digest
from ...functions.hydrology.regional_flow.methods import (
    ARIS,
    INPUT_FIELDS,
    METHODS,
    NOMINAL_AEPS,
    SOURCE,
    VERSION,
    Catchment,
    InputError,
    calculate,
    coordinates,
    partial_series_aep_percent,
    positive,
    require_reviewed_geometry,
)
from ...functions.hydrology.regional_schema import CATCHMENT_INPUT_UNITS, FLOW_FIELDS, InputConversion
from ...functions.hydrology.units import convert_value

RFFE_FIELDS = ("Catchment", "AreaKm2", "OutletX", "OutletY", "CentroidX", "CentroidY")
RFFE_REVIEW_FIELDS = (
    "catchment_id",
    "request_id",
    "aep_percent",
    "flow_m3s",
    "lower_m3s",
    "upper_m3s",
    "source",
)
OUTPUT_FIELDS = FLOW_FIELDS


@dataclass(frozen=True)
class RffeReview:
    """Engineer-normalised result, tied to a hashed request and an original response reference."""

    flow: float
    lower: float | None
    upper: float | None
    source: str
    request_id: str


@dataclass(frozen=True)
class CatchmentColumn:
    """An alternate CSV column, its explicit unit and the reference establishing it."""

    header: str
    unit: str
    source: str


def read_rows(path: Path, fields: tuple[str, ...]) -> list[dict[str, str]]:
    """Require exact column names; missing cell values are allowed, missing columns are not."""
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        headers = reader.fieldnames or []
        if len(headers) != len(set(headers)) or set(headers) != set(fields):
            msg = f"{path.name}: expected exactly these headers: {', '.join(fields)}"
            raise ValueError(msg)
        rows: list[dict[str, str]] = []
        for raw in reader:
            if None in raw or any(v is None for v in raw.values()):
                msg = f"{path.name}: wrong column count at line {reader.line_num}"
                raise ValueError(msg)
            rows.append({key: value.strip() for key, value in raw.items()})
    return rows


def _catchment_headers(columns: Mapping[str, CatchmentColumn]) -> tuple[str, ...]:
    for field, column in columns.items():
        if field not in CATCHMENT_INPUT_UNITS:
            msg = f"{field}: no alternate input column is supported for this field"
            raise ValueError(msg)
        if not column.header.strip() or column.header in INPUT_FIELDS or not column.source.strip():
            msg = f"{field}: an alternate header and source reference are required"
            raise ValueError(msg)
        try:
            convert_value(0, column.unit, CATCHMENT_INPUT_UNITS[field])
        except ValueError as exc:
            msg = f"{field}: invalid unit declaration for {column.header}: {exc}"
            raise ValueError(msg) from exc
    headers = tuple(columns[field].header if field in columns else field for field in INPUT_FIELDS)
    if len(headers) != len(set(headers)):
        msg = "Alternate catchment headers must be unique"
        raise ValueError(msg)
    return headers


def _normalise_catchment(row: dict[str, str], columns: Mapping[str, CatchmentColumn]) -> Catchment:
    conversions: dict[str, InputConversion] = {}
    for field, column in columns.items():
        supplied = row.pop(column.header)
        row[field] = supplied
        if supplied:
            target = CATCHMENT_INPUT_UNITS[field]
            effective = None
            error = ""
            try:
                if not re.fullmatch(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", supplied):
                    msg = "expected a single decimal number"
                    raise ValueError(msg)
                number = float(supplied)
                mantissa = supplied.lower().partition("e")[0]
                if number == 0 and any(digit in mantissa for digit in "123456789"):
                    msg = "supplied value is out of range"
                    raise ValueError(msg)
                effective = convert_value(number, column.unit, target)
            except ValueError as exc:
                error = f"{field}: invalid {column.header} ({column.unit}): {exc}"
            row[field] = "" if effective is None else str(effective)
            conversions[field] = InputConversion(
                supplied, column.unit, effective, target, column.source, column.header, error
            )
    return Catchment(row, conversions)


def read_catchments(path: Path, *, columns: Mapping[str, CatchmentColumn] | None = None) -> list[Catchment]:
    """Read reviewed catchments into canonical calculation units.

    Parameters
    ----------
    path : Path
        Reviewed catchment CSV, using canonical headers by default.
    columns : mapping of str to CatchmentColumn, optional
        Explicit alternate headers keyed by canonical field, e.g.
        `{"area_km2": CatchmentColumn("area_ha", "ha", "survey data dictionary")}`.
        Replace each declared canonical header with its alternate in the CSV.
        A declaration applies to every row, and blank cells stay blank.

    Returns
    -------
    list of Catchment
        Canonical values and supplied-to-effective records for declared values.
        Invalid alternate cells carry a local input failure in these records.

    Raises
    ------
    ValueError
        Missing, extra or ambiguous headers, invalid unit declaration, or
        invalid catchment identity.
    """
    declared = dict(columns or {})
    rows = read_rows(path, _catchment_headers(declared))
    if not rows:
        msg = "No catchment rows"
        raise ValueError(msg)
    seen: set[str] = set()
    for row in rows:
        key = row["catchment_id"]
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}", key) or key.endswith("."):
            msg = "catchment_id must use 1-80 safe ASCII letters/digits/._- and end other than dot"
            raise ValueError(msg)
        # Avoid Windows reserved device names and case-fold collisions in upstream file names.
        if re.fullmatch(r"(?i:CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])", key.split(".")[0]):
            msg = f"Reserved catchment_id: {key}"
            raise ValueError(msg)
        if key.casefold() in seen:
            msg = f"Duplicate catchment_id: {key}"
            raise ValueError(msg)
        seen.add(key.casefold())
    return [_normalise_catchment(row, declared) for row in rows]


def rffe_request(c: Catchment) -> tuple[dict[str, str | float], str]:
    """Build the documented Ryan RFFE v6 schema; never issue a network request."""
    require_reviewed_geometry(c)
    c.require("geometry_source")
    area = positive(c, "area_km2")
    outlet_lat, outlet_lon = coordinates(c, "outlet")
    centroid_lat, centroid_lon = coordinates(c, "centroid")
    # RFFE is Australian. Bounds are a guard against swapped/world coordinates,
    # not a service-domain or region-eligibility determination.
    for lat, lon in ((outlet_lat, outlet_lon), (centroid_lat, centroid_lon)):
        if not (-45 <= lat <= -9 and 112 <= lon <= 155):
            msg = "INVALID_RFFE_COORDINATES"
            raise InputError(msg, "outside mainland/Tasmania Australian coordinate guard")
    entry: dict[str, str | float] = {
        "Catchment": c.identifier,
        "AreaKm2": area,
        "OutletX": outlet_lon,
        "OutletY": outlet_lat,
        "CentroidX": centroid_lon,
        "CentroidY": centroid_lat,
    }
    key = hashlib.sha256(json.dumps(entry, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return entry, key


def parse_rffe_reviews(path: Path, request_ids: Mapping[str, str]) -> dict[tuple[str, float], RffeReview]:  # noqa: C901 - retain the benchmarked workflow order
    """Reject stale, duplicate, nonpositive, unsupported or incomplete reviewed rows."""
    accepted: dict[tuple[str, float], RffeReview] = {}

    def numeric(row: dict[str, str], key: str, *, optional: bool = False) -> float | None:
        if optional and not row[key]:
            return None
        try:
            value = float(row[key])
        except ValueError as exc:
            msg = f"{row['catchment_id']}: invalid {key}"
            raise ValueError(msg) from exc
        if not isfinite(value) or value <= 0:
            msg = f"{row['catchment_id']}: {key} must be finite and positive"
            raise ValueError(msg)
        return value

    for row in read_rows(path, RFFE_REVIEW_FIELDS):
        key = row["catchment_id"]
        if key not in request_ids or row["request_id"] != request_ids[key]:
            msg = f"{key}: unknown/stale RFFE request_id; check original request"
            raise ValueError(msg)
        # The blank review template can be filled incrementally; untouched rows are missing results.
        if not any(row[field] for field in ("flow_m3s", "lower_m3s", "upper_m3s", "source")):
            continue
        aep = numeric(row, "aep_percent")
        flow = numeric(row, "flow_m3s")
        if aep is None or flow is None:
            msg = f"{key}: incomplete RFFE event"
            raise ValueError(msg)
        if aep not in NOMINAL_AEPS:
            msg = f"{key}: unsupported RFFE AEP {aep}; no conversion/rounding"
            raise ValueError(msg)
        lo, hi = numeric(row, "lower_m3s", optional=True), numeric(row, "upper_m3s", optional=True)
        if (lo is None) != (hi is None) or (lo is not None and hi is not None and not lo <= flow <= hi):
            msg = f"{key}: RFFE interval missing or does not bracket estimate"
            raise ValueError(msg)
        if not row["source"]:
            msg = f"{key}: RFFE original source/version/retrieval reference required"
            raise ValueError(msg)
        if (key, aep) in accepted:
            msg = f"{key}: duplicate RFFE event {aep}"
            raise ValueError(msg)
        accepted[key, aep] = RffeReview(flow, lo, hi, row["source"], row["request_id"])
    for key in request_ids:
        events = sorted(((aep, r.flow) for (cid, aep), r in accepted.items() if cid == key), reverse=True)
        if any(later[1] < earlier[1] for earlier, later in pairwise(events)):
            msg = f"{key}: imported RFFE flows decrease as AEP decreases; review source"
            raise ValueError(msg)
    return accepted


def safe_cell(value: object) -> object:
    """Use the signed numeric text policy for catchment coordinate cells."""
    return _safe_cell(value, allow_signed_numeric_text=True)


def write_rows(path: Path, fields: Iterable[str], rows: Iterable[Mapping[str, object]]) -> None:
    write_safe_csv(path, fields, rows, allow_signed_numeric_text=True)


def write_json(path: Path, data: object) -> None:
    with path.open("x", encoding="utf-8") as stream:
        json.dump(data, stream, indent=2, allow_nan=False)
        stream.write("\n")


def run_workflow(  # noqa: C901 - retain the benchmarked workflow order
    inputs: Path,
    output: Path,
    *,
    rffe_results: Path | None = None,
    allow_extrapolation: bool = False,
    columns: Mapping[str, CatchmentColumn] | None = None,
) -> dict[str, int]:
    """Create only a new output folder; never modify source CSV or contact a service."""
    catchments = read_catchments(inputs, columns=columns)
    input_hash = digest(inputs)
    requests: list[dict[str, str | float]] = []
    request_ids: dict[str, str] = {}
    request_failures: dict[str, str] = {}
    for c in catchments:
        try:
            request, request_id = rffe_request(c)
            requests.append(request)
            request_ids[c.identifier] = request_id
        except InputError as exc:
            request_failures[c.identifier] = f"{exc.code}: {exc}"
    reviewed = parse_rffe_reviews(rffe_results, request_ids) if rffe_results is not None else {}
    rows: list[dict[str, object]] = []
    traces: list[dict[str, object]] = []
    for c in catchments:
        for method in METHODS:
            result = calculate(c, method, allow_extrapolation=allow_extrapolation)
            traces.append(
                {
                    "catchment_id": c.identifier,
                    "method": method,
                    "input": c.values,
                    **(
                        {"input_conversions": {key: asdict(record) for key, record in c.input_conversions.items()}}
                        if c.input_conversions
                        else {}
                    ),
                    "status": result.status,
                    "reason": result.reason,
                    "warnings": result.warnings,
                    "blocked_events": result.blocked,
                    "intermediate": result.trace,
                    "flows_m3s_by_ari": result.flows,
                    "source": SOURCE,
                }
            )
            for ari, nominal in zip(ARIS, NOMINAL_AEPS, strict=True):
                status = result.status
                reason = result.reason
                flow = result.flows.get(ari)
                if ari in result.blocked and flow is None and result.flows:
                    status, reason = "OUTSIDE_FACTOR_TABLE", result.blocked[ari]
                rows.append(
                    {
                        "catchment_id": c.identifier,
                        "method": method,
                        "source_ari_years": ari,
                        "nominal_aep_percent": nominal,
                        "aep_percent": partial_series_aep_percent(ari),
                        "aep_convention": "partial-series ARI; Poisson AEP (assumption); nominal label not exact",
                        "flow_m3s": flow,
                        "status": status,
                        "reason": reason,
                        "warnings": " | ".join(result.warnings),
                        "source": SOURCE,
                    }
                )
        for aep in NOMINAL_AEPS:
            r = reviewed.get((c.identifier, float(aep)))
            if c.identifier in request_failures:
                status, reason = "RFFE_INPUT_UNAVAILABLE", request_failures[c.identifier]
            elif r is None:
                status, reason = "RFFE_NOT_IMPORTED", "run existing approved RFFE tool and review service outputs"
            else:
                status, reason = "EXTERNAL_RESULT_REVIEW", "imported; service validation not performed here"
            rows.append(
                {
                    "catchment_id": c.identifier,
                    "method": "ARR_RFFE",
                    "nominal_aep_percent": aep,
                    "aep_percent": aep,
                    "aep_convention": "annual probability reported by RFFE reviewer",
                    "flow_m3s": r.flow if r else None,
                    "lower_m3s": r.lower if r else None,
                    "upper_m3s": r.upper if r else None,
                    "status": status,
                    "reason": reason,
                    "warnings": "RFFE method applicability and service response must be checked externally",
                    "source": r.source if r else "https://rffe.arr-software.org/",
                    "request_id": request_ids.get(c.identifier, ""),
                }
            )
    output.parent.mkdir(parents=True, exist_ok=True)
    with staged_new_output(output) as staged:
        staged.mkdir()
        write_rows(staged / "catchments.csv", INPUT_FIELDS, (c.values for c in catchments))
        write_rows(staged / "flow_comparison.csv", OUTPUT_FIELDS, rows)
        write_rows(staged / "input_catchments.csv", RFFE_FIELDS, requests)
        write_rows(
            staged / "rffe_request_manifest.csv",
            ("catchment_id", "request_id", "status", "reason"),
            (
                {
                    "catchment_id": c.identifier,
                    "request_id": request_ids.get(c.identifier, ""),
                    "status": "READY_FOR_REVIEW" if c.identifier in request_ids else "UNAVAILABLE",
                    "reason": request_failures.get(c.identifier, ""),
                }
                for c in catchments
            ),
        )
        write_rows(
            staged / "rffe_review_template.csv",
            RFFE_REVIEW_FIELDS,
            (
                {"catchment_id": c.identifier, "request_id": request_ids[c.identifier], "aep_percent": aep}
                for c in catchments
                if c.identifier in request_ids
                for aep in NOMINAL_AEPS
            ),
        )
        write_json(staged / "calculation_records.json", traces)
        counts: dict[str, int] = {}
        for row in rows:
            status = str(row["status"])
            counts[status] = counts.get(status, 0) + 1
        write_json(
            staged / "run_manifest.json",
            {
                "workflow_version": VERSION,
                "utc": datetime.now(UTC).isoformat(),
                "engineering_status": "experimental; no design acceptance",
                "input_file": inputs.name,
                "input_sha256": input_hash,
                "rffe_import_sha256": digest(rffe_results) if rffe_results else None,
                "allow_extrapolation": allow_extrapolation,
                "catchments": len(catchments),
                "rows": len(rows),
                "status_counts": counts,
                "outputs": {p.name: digest(p) for p in sorted(staged.iterdir())},
                "source_reference": SOURCE,
                "probability_note": "nominal comparison labels are not exact common AEPs",
            },
        )
    return counts
