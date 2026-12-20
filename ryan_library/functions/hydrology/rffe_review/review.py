"""Validate Ryan Tools interchange, preserve evidence and create unapproved comparison candidates."""

import csv
import hashlib
import io
import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import pairwise
from math import isfinite
from pathlib import Path
from typing import Protocol, cast

from ...versioning import get_tools_version
from ..rffe import parse_response, rffe_2016_aep_percent

VERSION = "0.2.0-review"
RYAN_COMMIT = "575409ad2a3f0be69ebdd052b54b8fd4aeec2480"
SERVICE = "https://rffe.arr-software.org/"
AEPS = (50, 20, 10, 5, 2, 1)
RFFE_2016_VERSION = "RFFE Model 2016 v1"
RFFE_2016_ENCODING = "rffe_2016_v1_reciprocal_label"
# Exact pairs observed in the service UI and its embedded results array, not a general ARI conversion.
RFFE_2016_AEP = {label: int(rffe_2016_aep_percent(label)) for label in (2, 5, 10, 20, 50, 100)}
RFFE_2016_COLUMNS = {
    "id_column": "Catchment",
    "aep_column": "aep",
    "flow_column": "flow",
    "lower_column": "lower_limit",
    "upper_column": "upper_limit",
}
REQUEST_FIELDS = ("Catchment", "AreaKm2", "OutletX", "OutletY", "CentroidX", "CentroidY")
MANIFEST_FIELDS = ("catchment_id", "request_id", "status", "reason")
GEOMETRY_FIELDS = (
    "catchment_id",
    "area_km2",
    "outlet_lon_deg",
    "outlet_lat_deg",
    "centroid_lon_deg",
    "centroid_lat_deg",
    "coordinate_crs",
    "geometry_source",
)
REVIEW_FIELDS = ("catchment_id", "request_id", "aep_percent", "flow_m3s", "lower_m3s", "upper_m3s", "source")
SCHEMA_FIELDS = (
    "native_headers",
    "id_column",
    "aep_column",
    "flow_column",
    "lower_column",
    "upper_column",
    "aep_unit",
    "flow_unit",
    "confidence_level_percent",
    "model_version",
    "schema_evidence",
)
RECEIPT_FIELDS = (
    "catchment_id",
    "request_id",
    "input_sha256",
    "native_sha256",
    "source_kind",
    "client_commit",
    "service_url",
    "model_version",
    "retrieved_utc",
    "outcome",
    "http_status",
    "detail",
    "raw_sha256",
    "submitted_payload_sha256",
    "submission_evidence",
    "approval_reference",
    "region_class",
    "nearest_gauge_km",
    "urban_percent",
    "significantly_modified",
    "atypical",
    "applicability_evidence",
    "service_warnings",
)
STATUS_FIELDS = ("catchment_id", "request_id", "status", "reason", "warnings", "events", "raw_sha256")
OUTCOMES = ("success", "timeout", "http_error", "unexpected_response", "no_response")


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def csv_rows(data: bytes, fields: tuple[str, ...], *, subset: bool = False) -> list[dict[str, str]]:
    """Read one byte snapshot, rejecting duplicate headers and ragged rows."""
    reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True)
    headers = reader.fieldnames or []
    if len(headers) != len(set(headers)) or not set(fields) <= set(headers):
        msg = f"Missing or duplicate headers; expected {fields}"
        raise ValueError(msg)
    if not subset and set(headers) != set(fields):
        msg = f"Unexpected headers; expected {fields}"
        raise ValueError(msg)
    rows: list[dict[str, str]] = []
    for row in reader:
        if None in row or any(v is None for v in row.values()):
            msg = f"Wrong column count at line {reader.line_num}"
            raise ValueError(msg)
        rows.append({k: v.strip() for k, v in row.items()})
    return rows


def safe_id(value: str) -> str:
    if (
        not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}", value)
        or value.endswith(".")
        or re.fullmatch(r"(?i:CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])", value.split(".", maxsplit=1)[0])
    ):
        msg = "Unsafe catchment ID"
        raise ValueError(msg)
    return value


def keyed(rows: list[dict[str, str]], field: str) -> dict[str, dict[str, str]]:
    result: dict[str, dict[str, str]] = {}
    seen: set[str] = set()
    for row in rows:
        key = safe_id(row[field])
        if key.casefold() in seen:
            msg = f"Duplicate catchment ID: {key}"
            raise ValueError(msg)
        result[key] = row
        seen.add(key.casefold())
    return result


def number(value: str) -> float:
    result = float(value)
    if not isfinite(result):
        msg = "Non-finite value"
        raise ValueError(msg)
    return result


@dataclass(frozen=True)
class Request:
    """PR #5 request identity and effective numeric inputs, not a service transaction ID."""

    identifier: str
    request_id: str
    values: dict[str, float | str]


def request_from_row(row: dict[str, str]) -> Request:
    """Validate Australia coordinate guard and recompute the pinned PR #5 handoff hash."""
    identifier = safe_id(row["Catchment"])
    values: dict[str, float | str] = {"Catchment": identifier}
    numbers = {field: number(row[field]) for field in REQUEST_FIELDS[1:]}
    if numbers["AreaKm2"] <= 0:
        msg = "Area must be positive km²"
        raise ValueError(msg)
    for x, y in (("OutletX", "OutletY"), ("CentroidX", "CentroidY")):
        if not 112 <= numbers[x] <= 155 or not -45 <= numbers[y] <= -9:
            msg = "Outside Australian coordinate guard: use signed longitude/latitude degrees"
            raise ValueError(msg)
    values.update(numbers)
    # Pinned PR #5 interchange contract, not a hash of an HTTP body or an authenticity signature.
    key = digest(json.dumps(values, sort_keys=True, separators=(",", ":")).encode())
    return Request(identifier, key, values)


def expected_payload(req: Request) -> dict[str, str]:
    """Expected form fields from the inspected Ryan v6 payload contract; no request is sent."""
    names = ("catchment_name", "area", "lono", "lato", "lonc", "latc")
    return {name: str(req.values[field]) for name, field in zip(names, REQUEST_FIELDS, strict=True)}


def payload_digest(payload: dict[str, str]) -> str:
    """Canonical field/value hash, distinct from PR #5 hash and HTTP wire bytes."""
    return digest(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode())


def load_handoff(snapshots: dict[str, bytes]) -> tuple[dict[str, Request], dict[str, dict[str, str]]]:  # noqa: C901 - retain the benchmarked validation and calculation order
    """Cross-check effective input, PR #5 manifest and original geometry provenance."""
    manifest = keyed(csv_rows(snapshots["rffe_request_manifest.csv"], MANIFEST_FIELDS), "catchment_id")
    geometry = keyed(csv_rows(snapshots["catchments.csv"], GEOMETRY_FIELDS, subset=True), "catchment_id")
    request_rows = keyed(csv_rows(snapshots["input_catchments.csv"], REQUEST_FIELDS), "Catchment")
    if not manifest or set(manifest) != set(geometry):
        msg = "Missing or mismatched manifest/geometry IDs"
        raise ValueError(msg)
    if any(r["status"] not in ("READY_FOR_REVIEW", "UNAVAILABLE") for r in manifest.values()):
        msg = "Unsupported PR #5 request status"
        raise ValueError(msg)
    for key, row in manifest.items():
        if row["status"] == "READY_FOR_REVIEW":
            if row["reason"]:
                msg = f"{key}: ready request has unexpected reason"
                raise ValueError(msg)
        elif row["request_id"] or not row["reason"]:
            msg = f"{key}: unavailable request requires blank ID and nonblank reason"
            raise ValueError(msg)
    ready = {key for key, row in manifest.items() if row["status"] == "READY_FOR_REVIEW"}
    if ready != set(request_rows):
        msg = "Request input IDs do not match READY_FOR_REVIEW manifest"
        raise ValueError(msg)
    requests: dict[str, Request] = {}
    for key, row in request_rows.items():
        req = request_from_row(row)
        if manifest[key]["request_id"] != req.request_id:
            msg = f"{key}: stale request hash"
            raise ValueError(msg)
        geo = geometry[key]
        if geo["coordinate_crs"] != "EPSG:4326" or not geo["geometry_source"]:
            msg = f"{key}: EPSG:4326 and reviewed geometry provenance required"
            raise ValueError(msg)
        for native, source in zip(REQUEST_FIELDS[1:], GEOMETRY_FIELDS[1:6], strict=True):
            if req.values[native] != number(geo[source]):
                msg = f"{key}: geometry and effective input disagree on {native}"
                raise ValueError(msg)
        requests[key] = req
    return requests, manifest


@dataclass(frozen=True)
class Event:
    aep: int
    flow: float
    lower: float
    upper: float


def parse_events(rows: list[dict[str, str]], schema: dict[str, str]) -> list[Event]:
    """Use explicit, reviewed native column mapping; never guess units, interpolate or fill."""
    events: dict[int, Event] = {}
    for row in rows:
        label = number(row[schema["aep_column"]])
        if schema["aep_unit"] == RFFE_2016_ENCODING and schema["model_version"] == RFFE_2016_VERSION:
            if label not in RFFE_2016_AEP:
                msg = f"Unsupported RFFE 2016 v1 native event label: {label}"
                raise ValueError(msg)
            key = RFFE_2016_AEP[int(label)]
        elif schema["aep_unit"] == "percent" and "synthetic" in schema["model_version"].casefold():
            if label not in AEPS:
                msg = f"Unsupported AEP percent: {label}"
                raise ValueError(msg)
            key = int(label)
        else:
            msg = "Unqualified model or event label encoding"
            raise ValueError(msg)
        if key in events:
            msg = f"Duplicate AEP: {key}"
            raise ValueError(msg)
        flow, lo, hi = (number(row[schema[field]]) for field in ("flow_column", "lower_column", "upper_column"))
        if not 0 < lo <= flow <= hi:
            msg = f"Invalid or unbracketed 90% interval at AEP {key}"
            raise ValueError(msg)
        events[key] = Event(key, flow, lo, hi)
    ordered = [events[aep] for aep in AEPS if aep in events]
    if any(b.flow < a.flow for a, b in pairwise(ordered)):
        msg = "Peak flows decrease as AEP decreases"
        raise ValueError(msg)
    return ordered


def read_schema(data: bytes) -> tuple[dict[str, str], tuple[str, ...]]:
    rows = csv_rows(data, SCHEMA_FIELDS)
    if len(rows) != 1:
        msg = "Exactly one response schema row required"
        raise ValueError(msg)
    schema = rows[0]
    headers = tuple(schema["native_headers"].split("|"))
    mapped = tuple(schema[key] for key in SCHEMA_FIELDS[1:6])
    if (
        not all(headers)
        or len(set(headers)) != len(headers)
        or schema["id_column"] != "Catchment"
        or len(set(mapped)) != 5
        or not set(mapped) <= set(headers)
        or schema["flow_unit"] != "m3/s"
        or schema["confidence_level_percent"] != "90"
        or not schema["model_version"]
        or not schema["schema_evidence"]
    ):
        msg = "Unverified mapping: distinct columns, m3/s and 90% interval required"
        raise ValueError(msg)
    if schema["model_version"] == RFFE_2016_VERSION:
        if (
            schema["aep_unit"] != RFFE_2016_ENCODING
            or any(schema[key] != value for key, value in RFFE_2016_COLUMNS.items())
            or set(headers) != set(RFFE_2016_COLUMNS.values())
        ):
            msg = "RFFE 2016 v1 requires the observed native event labels and exact columns"
            raise ValueError(msg)
    elif not (
        "synthetic" in schema["model_version"].casefold()
        and schema["aep_unit"] == "percent"
        and schema["aep_column"] != "aep"
    ):
        msg = "Unqualified response model or event label encoding"
        raise ValueError(msg)
    return schema, headers


def applicability(req: Request, receipt: dict[str, str]) -> tuple[str, list[str]]:  # noqa: C901 - retain the benchmarked validation and calculation order
    """Screen official limits from explicit locally reviewed observations; never infer region from coordinates."""
    warnings: list[str] = []
    area = float(req.values["AreaKm2"])
    if area < 0.5 or area > 1000:
        warnings.append("LOW_ACCURACY_AREA")
    region = receipt["region_class"]
    if region == "arid":
        warnings.append("LOW_ACCURACY_ARID; 2016 v1 changelog reports temporary result suspension")
    if region == "fringe":
        warnings.append("FRINGE_INTERPOLATION_REVIEW")
    if receipt["atypical"] == "yes":
        warnings.append("ATYPICAL_CATCHMENT_REVIEW")
    urban = number(receipt["urban_percent"]) if receipt["urban_percent"] else None
    if urban is not None and not 0 <= urban <= 100:
        msg = "Invalid urban percentage"
        raise ValueError(msg)
    if (urban is not None and urban > 10) or receipt["significantly_modified"] == "yes":
        return "UNSUITABLE", warnings
    if not receipt["nearest_gauge_km"] or urban is None:
        return "APPLICABILITY_UNVERIFIED", warnings
    distance = number(receipt["nearest_gauge_km"])
    if distance < 0:
        msg = "Invalid nearest-gauge distance or urban percentage"
        raise ValueError(msg)
    if distance > 300:
        warnings.append("LOW_ACCURACY_GAUGE_DISTANCE")
    if (
        region not in ("data_rich", "arid", "fringe")
        or receipt["significantly_modified"] != "no"
        or receipt["atypical"] not in ("yes", "no")
        or not receipt["applicability_evidence"]
    ):
        return "APPLICABILITY_UNVERIFIED", warnings
    return "REVIEW_CANDIDATE", warnings


def verify_receipt(req: Request, receipt: dict[str, str], input_sha: str, native_sha: str) -> None:  # noqa: C901 - retain the benchmarked validation and calculation order
    """Validate recorded capture metadata. These are attestations, not independent proof of retrieval."""
    if receipt["request_id"] != req.request_id or receipt["input_sha256"] != input_sha:
        msg = "Stale request or input snapshot"
        raise ValueError(msg)
    if receipt["native_sha256"] != native_sha:
        msg = "Native CSV snapshot mismatch"
        raise ValueError(msg)
    if receipt["source_kind"] not in ("synthetic", "authorized_reference", "approved_local"):
        msg = "Unknown data approval category"
        raise ValueError(msg)
    if not receipt["approval_reference"]:
        msg = "Missing approval reference"
        raise ValueError(msg)
    if receipt["client_commit"] != RYAN_COMMIT:
        msg = "Unqualified Ryan Tools revision"
        raise ValueError(msg)
    stamp = datetime.fromisoformat(receipt["retrieved_utc"])
    offset = stamp.utcoffset()
    if offset is None or offset.total_seconds() != 0:
        msg = "Retrieval timestamp must be timezone-aware UTC"
        raise ValueError(msg)
    if receipt["outcome"] not in OUTCOMES:
        msg = "Unknown retrieval outcome"
        raise ValueError(msg)
    if receipt["outcome"] == "success":
        if receipt["service_url"] != SERVICE or receipt["http_status"] != "200":
            msg = "Success requires verified HTTPS service endpoint and HTTP 200"
            raise ValueError(msg)
        if not receipt["service_warnings"]:
            msg = "Record service warnings, or explicitly state none observed"
            raise ValueError(msg)
        if receipt["submitted_payload_sha256"] != payload_digest(expected_payload(req)):
            msg = "Submitted payload hash differs from prepared Ryan form fields"
            raise ValueError(msg)
        if not receipt["submission_evidence"]:
            msg = "Missing capture evidence for submitted inputs and HTTPS transport"
            raise ValueError(msg)
        if not receipt["model_version"]:
            msg = "Missing observed model version"
            raise ValueError(msg)
        if receipt["source_kind"] != "synthetic" and receipt["model_version"] != RFFE_2016_VERSION:
            msg = "Unqualified response model for a non-synthetic capture"
            raise ValueError(msg)


def safe_cell(value: object) -> object:
    """Keep analyst-opened CSV text from executing as formulas."""
    if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
        return "'" + value
    return value


def write_csv(path: Path, fields: tuple[str, ...], rows: list[dict[str, object]]) -> None:
    with path.open("x", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(fields))
        writer.writeheader()
        writer.writerows({k: safe_cell(v) for k, v in row.items()} for row in rows)


class NativeTable(Protocol):
    def to_dict(self, *, orient: str) -> object: ...


def replay_response(raw: bytes, schema: dict[str, str]) -> list[Event]:
    """Reparse captured bytes with the installed Ryan Tools client without a network request."""
    table, _ = parse_response(raw.decode("utf-8"))
    records = cast(NativeTable, table).to_dict(orient="records")
    if not isinstance(records, list):
        msg = "Ryan parser did not return records"
        raise ValueError(msg)
    rows: list[dict[str, str]] = []
    for record in cast(list[object], records):
        if not isinstance(record, dict):
            msg = "Ryan parser returned non-record data"
            raise ValueError(msg)
        typed = cast(dict[object, object], record)
        # Ryan's process method adds Catchment after parse; that ID is not part of the raw array.
        expected_columns = set(schema["native_headers"].split("|")) - {schema["id_column"]}
        if set(typed) != expected_columns:
            msg = "Raw parsed table columns disagree with the reviewed schema"
            raise ValueError(msg)
        rows.append({str(k): str(value) for k, value in typed.items()})
    return parse_events(rows, schema)


def run_review(handoff: Path, capture: Path, output: Path, *, replay_raw: bool = False) -> dict[str, int]:  # noqa: C901 - retain the benchmarked validation and calculation order
    """Review offline, publish to a fresh directory, retain inputs and raw bytes even for failed captures."""
    handoff_files = {
        name: (handoff / name).read_bytes()
        for name in (
            "input_catchments.csv",
            "rffe_request_manifest.csv",
            "catchments.csv",
        )
    }
    requests, manifest = load_handoff(handoff_files)
    replay = replay_response if replay_raw else None
    input_sha = digest(handoff_files["input_catchments.csv"])
    evidence: dict[str, bytes] = {f"handoff/{name}": data for name, data in handoff_files.items()}
    for name in (
        "capture_receipts.csv",
        "response_schema.csv",
        "rffe_results.csv",
        "failed_catchments.csv",
        "all_catchment_results.csv",
    ):
        path = capture / name
        if path.is_file():
            evidence[f"capture/{name}"] = path.read_bytes()
    receipts = (
        keyed(csv_rows(evidence["capture/capture_receipts.csv"], RECEIPT_FIELDS), "catchment_id")
        if "capture/capture_receipts.csv" in evidence
        else {}
    )
    if not set(receipts) <= set(requests):
        msg = "Receipt refers to unknown or unavailable catchment"
        raise ValueError(msg)
    native = evidence.get("capture/rffe_results.csv")
    native_sha = digest(native) if native is not None else ""
    schema_data = evidence.get("capture/response_schema.csv")
    schema: dict[str, str] = {}
    grouped: dict[str, list[dict[str, str]]] = {key: [] for key in requests}
    schema_error = ""
    try:
        if schema_data is None:
            msg = "Response schema mapping absent"
            raise ValueError(msg)
        schema, headers = read_schema(schema_data)
        if native is not None:
            for row in csv_rows(native, headers):
                key = row[schema["id_column"]]
                if key not in requests:
                    msg = "Native results contain unknown catchment ID"
                    raise ValueError(msg)
                grouped[key].append(row)
    except (ValueError, csv.Error) as exc:
        schema_error = str(exc)

    statuses: list[dict[str, object]] = []
    candidates: list[dict[str, object]] = []
    counts: dict[str, int] = {}
    for key, manifest_row in manifest.items():
        request = requests.get(key)
        receipt = receipts.get(key)
        warnings: list[str] = []
        events: list[Event] = []
        raw_sha = ""
        reason = ""
        if request is None:
            status, reason = "INPUT_UNAVAILABLE", manifest_row["reason"]
        else:
            # Derive the only admissible filename from the already validated ID; never follow a receipt path.
            raw_path = capture / f"{key}_rffe.txt"
            raw = raw_path.read_bytes() if raw_path.is_file() else None
            if raw is not None:
                evidence[f"capture/{raw_path.name}"] = raw
                raw_sha = digest(raw)
            if receipt is None:
                status, reason = "MISSING_RECEIPT", "No capture metadata; cannot associate native data with request"
            else:
                if receipt["service_warnings"] and receipt["service_warnings"] != "none observed":
                    warnings.append("SERVICE: " + receipt["service_warnings"])
                try:
                    verify_receipt(request, receipt, input_sha, native_sha)
                    if receipt["raw_sha256"] != raw_sha:
                        msg = "Raw-response snapshot mismatch"
                        raise ValueError(msg)
                except ValueError as exc:
                    status, reason = "UNVERIFIED_EVIDENCE", str(exc)
                else:
                    if receipt["outcome"] != "success":
                        status = "RETRIEVAL_FAILED"
                        reason = f"{receipt['outcome']}: {receipt['detail'] or 'No diagnostic recorded'}"
                        if grouped[key]:
                            warnings.append("UNEXPECTED_NATIVE_ROWS_ON_FAILURE")
                    elif not raw:
                        status, reason = "MISSING_RAW_RESPONSE", "Successful retrieval requires nonempty raw HTML"
                    elif b"<script>" not in raw or b"results =" not in raw:
                        status, reason = "INVALID_RESPONSE", "Raw response lacks pinned Ryan response markers"
                    elif native is None:
                        status, reason = "MISSING_NATIVE_RESULTS", "Ryan Tools results CSV absent"
                    elif schema_error:
                        status, reason = "SCHEMA_ERROR", schema_error
                    elif schema["model_version"] != receipt["model_version"]:
                        status, reason = "SCHEMA_ERROR", "Receipt and mapped response model versions differ"
                    else:
                        try:
                            events = parse_events(grouped[key], schema)
                            if replay is not None:
                                if replay(raw, schema) != events:
                                    msg = "Native CSV disagrees with Ryan Tools raw-response replay"
                                    raise ValueError(msg)
                            elif receipt["source_kind"] == "synthetic":
                                warnings.append("RAW_REPLAY_NOT_RUN")
                        except (ValueError, KeyError, TypeError) as exc:
                            status, reason = "INVALID_RESPONSE", str(exc)
                        else:
                            if len(events) != len(AEPS):
                                status = "INCOMPLETE_RESPONSE"
                                missing = [str(aep) for aep in AEPS if aep not in {event.aep for event in events}]
                                reason = "Missing AEP percent: " + ", ".join(missing)
                            elif replay is None and receipt["source_kind"] != "synthetic":
                                status, reason = (
                                    "UNVERIFIED_EVIDENCE",
                                    "Non-synthetic responses require raw replay",
                                )
                            else:
                                try:
                                    status, applicability_warnings = applicability(request, receipt)
                                    warnings.extend(applicability_warnings)
                                except ValueError as exc:
                                    status, reason = "APPLICABILITY_UNVERIFIED", str(exc)
                                else:
                                    reason = {
                                        "REVIEW_CANDIDATE": "Complete structurally valid response; engineer review required",
                                        "UNSUITABLE": "Official RFFE exclusion: urban development or altered runoff",
                                        "APPLICABILITY_UNVERIFIED": "Missing or unknown applicability evidence",
                                    }[status]
                                if status == "REVIEW_CANDIDATE" and receipt["source_kind"] != "synthetic":
                                    status = "UNVERIFIED_EVIDENCE"
                                    reason = "Historical capture HTTP client is not qualified for secure live retrieval"
                                if status == "REVIEW_CANDIDATE":
                                    source = (
                                        f"{receipt['source_kind'].upper()} UNAPPROVED CANDIDATE; {receipt['service_url']}; "
                                        f"model={receipt['model_version']}; event_encoding={schema['aep_unit']}; "
                                        f"retrieved={receipt['retrieved_utc']}; "
                                        f"Ryan={receipt['client_commit']}; raw=capture/{raw_path.name}; "
                                        f"sha256={raw_sha}; receipt=capture/capture_receipts.csv; "
                                        f"warnings={' | '.join(warnings) or 'none recorded'}"
                                    )
                                    for event in events:
                                        candidates.append(
                                            {
                                                "catchment_id": key,
                                                "request_id": request.request_id,
                                                "aep_percent": event.aep,
                                                "flow_m3s": event.flow,
                                                "lower_m3s": event.lower,
                                                "upper_m3s": event.upper,
                                                "source": source,
                                            }
                                        )
        statuses.append(
            {
                "catchment_id": key,
                "request_id": manifest_row["request_id"],
                "status": status,
                "reason": reason,
                "warnings": " | ".join(warnings),
                "events": len(events),
                "raw_sha256": raw_sha,
            }
        )
        counts[status] = counts.get(status, 0) + 1

    # All data is read and validated before publication; a lost/partial directory has no completion marker.
    output.mkdir(parents=True, exist_ok=False)
    for name, data in evidence.items():
        destination = output / name
        destination.parent.mkdir(exist_ok=True)
        with destination.open("xb") as stream:
            stream.write(data)
    write_csv(output / "catchment_status.csv", STATUS_FIELDS, statuses)
    write_csv(output / "rffe_review_candidate.csv", REVIEW_FIELDS, candidates)
    completion = {
        "version": VERSION,
        "utc": datetime.now(UTC).isoformat(),
        "engineering_status": "unapproved offline candidates; not authenticated service results",
        "ryan_source_commit": RYAN_COMMIT,
        "ryan_replay_version": get_tools_version() if replay is not None else None,
        "counts": counts,
        "candidate_rows": len(candidates),
        "outputs": {
            p.relative_to(output).as_posix(): digest(p.read_bytes()) for p in sorted(output.rglob("*")) if p.is_file()
        },
    }
    with (output / "review_manifest.json").open("x", encoding="utf-8") as stream:
        json.dump(completion, stream, indent=2, allow_nan=False)
        stream.write("\n")
    return counts


def check_handoff(handoff: Path) -> int:
    """Read-only preflight. Returns count of valid requests, never submits any data."""
    requests, _ = load_handoff(
        {
            name: (handoff / name).read_bytes()
            for name in (
                "input_catchments.csv",
                "rffe_request_manifest.csv",
                "catchments.csv",
            )
        }
    )
    return len(requests)


def prepare_capture(handoff: Path, output: Path) -> int:
    """Write only a new local staging folder with expected fields and blank evidence templates."""
    snapshots = {
        name: (handoff / name).read_bytes()
        for name in (
            "input_catchments.csv",
            "rffe_request_manifest.csv",
            "catchments.csv",
        )
    }
    requests, _ = load_handoff(snapshots)
    if not requests:
        msg = "No eligible requests to prepare"
        raise ValueError(msg)
    output.mkdir(parents=True, exist_ok=False)
    with (output / "input_catchments.csv").open("xb") as stream:
        stream.write(snapshots["input_catchments.csv"])
    input_sha = digest(snapshots["input_catchments.csv"])
    write_csv(
        output / "capture_receipts_template.csv",
        RECEIPT_FIELDS,
        [
            {
                "catchment_id": req.identifier,
                "request_id": req.request_id,
                "input_sha256": input_sha,
                "client_commit": RYAN_COMMIT,
            }
            for req in requests.values()
        ],
    )
    write_csv(
        output / "response_schema_template.csv",
        SCHEMA_FIELDS,
        [
            {
                "native_headers": "|".join(RFFE_2016_COLUMNS.values()),
                **RFFE_2016_COLUMNS,
                "aep_unit": RFFE_2016_ENCODING,
                "flow_unit": "m3/s",
                "confidence_level_percent": "90",
                "model_version": RFFE_2016_VERSION,
            }
        ],
    )
    with (output / "prepared_requests.json").open("x", encoding="utf-8") as stream:
        json.dump(
            {
                "notice": "Expected fields only; no request made; never treat this as captured evidence",
                "input_sha256": input_sha,
                "requests": [
                    {
                        "request_id": req.request_id,
                        "expected_payload": expected_payload(req),
                        "expected_payload_sha256": payload_digest(expected_payload(req)),
                    }
                    for req in requests.values()
                ],
            },
            stream,
            indent=2,
            allow_nan=False,
        )
        stream.write("\n")
    return len(requests)
