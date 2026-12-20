"""Manifest-bound selection of existing results, without regression recalculation."""

import csv
import hashlib
import io
import json
import re
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from itertools import pairwise
from math import expm1, isclose, isfinite
from pathlib import Path
from typing import cast

from ..regional_schema import COMPARISON_FIELDS, FLOW_FIELDS

METHODS: tuple[str, ...] = ("FLAVELL_PILBARA_2000", "FLAVELL_PILBARA_2006")
ARIS: tuple[int, ...] = (2, 5, 10, 20, 50, 100)
NOMINAL: dict[int, int] = dict(zip(ARIS, (50, 20, 10, 5, 2, 1), strict=True))
SOURCE = "Flavell (2012), doi:10.7158/W11-865.2012.16.1"
CONVENTION = "partial-series ARI; Poisson AEP (assumption); nominal label not exact"
WORKBOOK = (
    "Chain-Frost/excel-resources Regional Method Flow v2.xlsx; "
    "RFFP2006 Pilbara!Q14,Q15:V16,Q18:V18; "
    "LFS SHA-256 8867d72b4a28512d77642cc660e11157b3e05394fcd4f2a343f9800645d1f1a1"
)
COMPARISON = "PILBARA_RFFP_WORKBOOK_MAX"
REVIEW = "DIAGNOSTIC_REVIEW"
UNAVAILABLE = "UNAVAILABLE"
QA = "INPUT_ENGINEERING_REVIEW_UNVERIFIED"
SOURCE_FILES = (
    "catchments.csv",
    "flow_comparison.csv",
    "calculation_records.json",
    "input_catchments.csv",
    "rffe_request_manifest.csv",
    "rffe_review_template.csv",
)
OUTPUT_FIELDS = COMPARISON_FIELDS


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def object_dict(value: object, label: str) -> dict[str, object]:
    if not isinstance(value, dict) or not all(isinstance(k, str) for k in cast(dict[object, object], value)):
        msg = f"{label}: expected JSON object"
        raise ValueError(msg)
    return cast(dict[str, object], value)


def json_object(data: bytes, label: str) -> dict[str, object]:
    return object_dict(json.loads(data), label)


def read_csv(data: bytes, *, fields: tuple[str, ...] | None = None) -> list[dict[str, str]]:
    """Read exact source headers and reject ragged rows."""
    reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig"), newline=""))
    headers = reader.fieldnames or []
    if len(headers) != len(set(headers)) or "catchment_id" not in headers:
        msg = "missing or duplicate CSV headers"
        raise ValueError(msg)
    if fields is not None and set(headers) != set(fields):
        msg = "unsupported flow comparison CSV headers"
        raise ValueError(msg)
    rows: list[dict[str, str]] = []
    for row in reader:
        if None in row or any(value is None for value in row.values()):
            msg = f"ragged CSV row at line {reader.line_num}"
            raise ValueError(msg)
        rows.append(row)
    return rows


def positive_number(value: str) -> float | None:
    try:
        number = float(value)
    except ValueError:
        return None
    return number if isfinite(number) and number > 0 else None


@dataclass(frozen=True)
class Child:
    """One source result and immutable CSV data-record number (header excluded)."""

    number: int
    row: Mapping[str, str]
    trace: Mapping[str, object] | None


def inspect_child(child: Child | None, method: str, catchment: str, ari: int) -> tuple[float | None, str]:  # noqa: C901 - retain the benchmarked validation and calculation order
    if child is None:
        return None, "MISSING_CHILD"
    row = child.row
    if (row["catchment_id"], row["method"], row["source_ari_years"]) != (catchment, method, str(ari)):
        return None, "MISMATCHED_CHILD_IDENTITY"
    actual = positive_number(row["aep_percent"])
    expected = -100.0 * expm1(-1.0 / ari)
    if (
        row["aep_convention"] != CONVENTION
        or positive_number(row["nominal_aep_percent"]) != NOMINAL[ari]
        or actual is None
        or not isclose(actual, expected, rel_tol=0.0, abs_tol=1e-12)
        or row["source"] != SOURCE
        or any(row[k] for k in ("request_id", "lower_m3s", "upper_m3s"))
    ):
        return None, "INCOMPATIBLE_EVENT_OR_SOURCE"
    if row["status"] != "CALCULATED_REVIEW":
        return None, f"CHILD_STATUS_{row['status'] or 'MISSING'}"
    if row["reason"] or "OUTSIDE_SAMPLE:" in row["warnings"]:
        return None, "CHILD_REASON_OR_EXTRAPOLATION_WARNING"
    flow = positive_number(row["flow_m3s"])
    if flow is None:
        return None, "INVALID_CHILD_FLOW"
    trace = child.trace
    if (
        trace is None
        or trace.get("status") != row["status"]
        or trace.get("source") != SOURCE
        or trace.get("reason") != row["reason"]
    ):
        return None, "MISSING_OR_INCONSISTENT_TRACE"
    blocked = trace.get("blocked_events")
    if not isinstance(blocked, dict) or str(ari) in blocked:
        return None, "TRACE_EVENT_BLOCKED_OR_MALFORMED"
    trace_flows = trace.get("flows_m3s_by_ari")
    warnings = trace.get("warnings")
    if not isinstance(warnings, list) or not all(isinstance(w, str) for w in cast(list[object], warnings)):
        return None, "INCONSISTENT_TRACE_WARNINGS"
    if " | ".join(cast(list[str], warnings)) != row["warnings"]:
        return None, "INCONSISTENT_TRACE_WARNINGS"
    if not isinstance(trace_flows, dict) or cast(dict[object, object], trace_flows).get(str(ari)) != flow:
        return None, "INCONSISTENT_TRACE_FLOW"
    return flow, ""


def compare_event(
    catchment: str, ari: int, first: Child | None, second: Child | None, *, held: bool = False
) -> dict[str, object]:
    """Select only two eligible, matching source-event results; never infer design acceptance."""
    a, reason_a = inspect_child(first, METHODS[0], catchment, ari)
    b, reason_b = inspect_child(second, METHODS[1], catchment, ari)
    reasons = [f"{method}: {reason}" for method, reason in zip(METHODS, (reason_a, reason_b), strict=True) if reason]
    if held:
        a = b = None
        reasons.append("ENGINEERING_HOLD: catchment has a declared input hold")
    selected: float | None = None
    controller = ""
    actual: float | None = None
    if a is not None and b is not None and first is not None and second is not None:
        actual = positive_number(first.row["aep_percent"])
        if actual != positive_number(second.row["aep_percent"]):
            reasons.append("CHILD_ANNUAL_AEP_MISMATCH")
            actual = None
        else:
            selected = max(a, b)
            controller = "BOTH" if a == b else METHODS[0] if a > b else METHODS[1]
    result: dict[str, object] = {
        "catchment_id": catchment,
        "comparison": COMPARISON,
        "source_ari_years": ari,
        "nominal_aep_percent": NOMINAL[ari],
        "aep_percent": actual,
        "aep_convention": CONVENTION,
        "flow_2000_m3s": a,
        "flow_2006_m3s": b,
        "combined_flow_m3s": selected,
        "controlling_method": controller,
        "comparison_status": REVIEW if selected is not None else UNAVAILABLE,
        "reason": " | ".join(reasons),
        "engineering_status": QA,
        "comparison_warnings": "Workbook convention only; not a published regression, confidence bound or design selection",
    }
    for suffix, child in zip(("2000", "2006"), (first, second), strict=True):
        for field in ("status", "reason", "warnings"):
            result[f"{field}_{suffix}"] = child.row[field] if child else ""
        result[f"source_row_{suffix}"] = child.number if child else None
    return result


def load_source(source: Path) -> tuple[dict[str, object], str, dict[str, bytes]]:
    raw = (source / "run_manifest.json").read_bytes()
    manifest = json_object(raw, "run manifest")
    if (
        manifest.get("workflow_version") != "0.1.0-review"
        or manifest.get("source_reference") != SOURCE
        or manifest.get("engineering_status") != "experimental; no design acceptance"
        or not isinstance(manifest.get("allow_extrapolation"), bool)
    ):
        msg = "unsupported Pilbara run manifest version or provenance"
        raise ValueError(msg)
    hashes = object_dict(manifest.get("outputs"), "manifest outputs")
    if set(hashes) != set(SOURCE_FILES):
        msg = "unsupported or incomplete manifest output set"
        raise ValueError(msg)
    original_hash = manifest.get("input_sha256")
    if not isinstance(original_hash, str) or not re.fullmatch("[0-9a-f]{64}", original_hash):
        msg = "manifest missing original input SHA-256"
        raise ValueError(msg)
    files = {name: (source / name).read_bytes() for name in SOURCE_FILES}
    for name, data in files.items():
        if digest(data) != hashes[name]:
            msg = f"manifest hash mismatch: {name}"
            raise ValueError(msg)
    return manifest, digest(raw), files


def index_source(  # noqa: C901 - retain the benchmarked validation and calculation order
    manifest: Mapping[str, object], files: Mapping[str, bytes]
) -> tuple[list[str], dict[tuple[str, str, int], Child], set[str]]:
    snapshots = read_csv(files["catchments.csv"])
    catchments = [row["catchment_id"] for row in snapshots]
    if (
        not catchments
        or len({cid.casefold() for cid in catchments}) != len(catchments)
        or any(not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}", cid) or cid.endswith(".") for cid in catchments)
        or manifest.get("catchments") != len(catchments)
    ):
        msg = "manifest/catchment identities inconsistent"
        raise ValueError(msg)
    inputs = dict(zip(catchments, snapshots, strict=True))
    ids = set(catchments)
    held = {
        cid
        for cid, snapshot in inputs.items()
        if "ENGINEERING HOLD"
        in (snapshot.get("geometry_source", "") + " | " + snapshot.get("slope_source", "")).upper()
    }
    raw_traces: object = json.loads(files["calculation_records.json"])
    if not isinstance(raw_traces, list):
        msg = "calculation records must be an array"
        raise ValueError(msg)
    traces: dict[tuple[str, str], dict[str, object]] = {}
    for raw in cast(list[object], raw_traces):
        trace = object_dict(raw, "calculation record")
        cid, method = trace.get("catchment_id"), trace.get("method")
        if not isinstance(cid, str) or cid not in ids or not isinstance(method, str) or method not in METHODS:
            msg = "unknown calculation record identity"
            raise ValueError(msg)
        if (cid, method) in traces:
            msg = "duplicate calculation record identity"
            raise ValueError(msg)
        source_input = object_dict(trace.get("input"), "calculation input")
        # The snapshot protects the run against accidentally mixed calculation records.
        # PR #5 may prefix spreadsheet-sensitive text with an apostrophe when writing CSV.
        snapshot = inputs[cid]
        if set(source_input) != set(snapshot) or any(
            not isinstance(value, str) or snapshot[key] not in (value, "'" + value)
            for key, value in source_input.items()
        ):
            msg = "calculation input differs from catchment snapshot"
            raise ValueError(msg)
        traces[cid, method] = trace
    rows = read_csv(files["flow_comparison.csv"], fields=FLOW_FIELDS)
    if manifest.get("rows") != len(rows) or manifest.get("status_counts") != dict(Counter(r["status"] for r in rows)):
        msg = "manifest row/status count mismatch"
        raise ValueError(msg)
    indexed: dict[tuple[str, str, int], Child] = {}
    for number, row in enumerate(rows, 1):
        cid, method = row["catchment_id"], row["method"]
        if cid not in ids:
            msg = "flow row names an unknown catchment"
            raise ValueError(msg)
        if method == "ARR_RFFE":
            continue  # RFFE is never a child, regardless of its labels or magnitude.
        if method not in METHODS or row["source_ari_years"] not in {str(a) for a in ARIS}:
            msg = "unsupported method or source ARI"
            raise ValueError(msg)
        key = (cid, method, int(row["source_ari_years"]))
        if key in indexed:
            msg = "duplicate source flow key"
            raise ValueError(msg)
        indexed[key] = Child(number, row, traces.get((cid, method)))
        evidence = (row["reason"] + " | " + row["warnings"]).upper().replace("_", " ")
        if "ENGINEERING HOLD" in evidence:
            held.add(cid)
    return catchments, indexed, held


def safe_cell(value: object) -> object:
    if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
        return "'" + value
    return value


def run_comparison(source: Path, output: Path) -> dict[str, int]:
    """Read one completed run and create a traceable, separate comparison; no overwrite."""
    if output.resolve().is_relative_to(source.resolve()):
        msg = "output must be outside the source run"
        raise ValueError(msg)
    manifest, manifest_hash, files = load_source(source)
    catchments, indexed, held = index_source(manifest, files)
    rows: list[dict[str, object]] = []
    source_csv_hash = digest(files["flow_comparison.csv"])
    for cid in catchments:
        group = [
            compare_event(
                cid, ari, indexed.get((cid, METHODS[0], ari)), indexed.get((cid, METHODS[1], ari)), held=cid in held
            )
            for ari in ARIS
        ]
        # Do not repair curves. Signal a decreasing diagnostic or child sequence across available events.
        for field in ("flow_2000_m3s", "flow_2006_m3s", "combined_flow_m3s"):
            values = [v for row in group if isinstance(v := row[field], float)]
            if any(b < a for a, b in pairwise(values)):
                for row in group:
                    row["comparison_warnings"] = f"{row['comparison_warnings']} | NONMONOTONIC_CURVE: {field}"
        for row in group:
            row.update(
                source_manifest_sha256=manifest_hash,
                source_flow_csv_sha256=source_csv_hash,
                input_sha256=manifest["input_sha256"],
            )
        rows.extend(group)
    # The manifest is written last; a failed write cannot look like a completed run.
    output.mkdir(parents=True, exist_ok=False)
    csv_path = output / "pilbara_rffp_comparison.csv"
    with csv_path.open("x", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=OUTPUT_FIELDS)
        writer.writeheader()
        writer.writerows({k: safe_cell(v) for k, v in row.items()} for row in rows)
    counts = dict(Counter(str(row["comparison_status"]) for row in rows))
    metadata = {
        "comparison_version": "0.1.0-review",
        "comparison": COMPARISON,
        "source_workflow_version": manifest["workflow_version"],
        "source_manifest_sha256": manifest_hash,
        "source_output_hashes": manifest["outputs"],
        "source_input_sha256": manifest["input_sha256"],
        "source_allow_extrapolation": manifest["allow_extrapolation"],
        "source_reference": SOURCE,
        "workbook_reference": WORKBOOK,
        "engineering_status": QA,
        "units": "m3/s",
        "source_row_number_basis": "CSV data records, one-based, header excluded",
        "source_trace_key": ["catchment_id", "method"],
        "rows": len(rows),
        "status_counts": counts,
        "outputs": {csv_path.name: digest(csv_path.read_bytes())},
    }
    with (output / "comparison_manifest.json").open("x", encoding="utf-8") as stream:
        json.dump(metadata, stream, indent=2, allow_nan=False)
        stream.write("\n")
    return counts
