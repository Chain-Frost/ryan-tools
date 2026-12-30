"""Read frozen PR #5/#19 artifacts and construct an auditable report; no hydrology maths."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
from collections import Counter
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from typing import cast

from ..regional_schema import CATCHMENT_FIELDS, COMPARISON_FIELDS, FLOW_FIELDS

VERSION = "0.1.0-review"
METHODS = ("FLAVELL_PILBARA_2000", "FLAVELL_PILBARA_2006", "ARR_RFFE")
ARIS = (2, 5, 10, 20, 50, 100)
AEPS = (50, 20, 10, 5, 2, 1)
ARI_BASIS = "partial-series ARI; Poisson AEP (assumption); nominal label not exact"
RFFE_BASIS = "annual probability reported by RFFE reviewer"
SOURCE = "Flavell (2012), doi:10.7158/W11-865.2012.16.1"
SOURCE_STATUS = "experimental; no design acceptance"
REPORT_STATUS = "EXPERIMENTAL — ENGINEERING REVIEW REQUIRED; NO DESIGN ACCEPTANCE"
COMPARISON = "PILBARA_RFFP_WORKBOOK_MAX"
FILES = (
    "catchments.csv",
    "flow_comparison.csv",
    "calculation_records.json",
    "input_catchments.csv",
    "rffe_request_manifest.csv",
    "rffe_review_template.csv",
)
RESULT_STATUSES = {"CALCULATED_REVIEW", "EXTRAPOLATED_REVIEW", "EXTERNAL_RESULT_REVIEW"}
BLOCKED_STATUSES = {
    "MISSING_INPUT",
    "INVALID_INPUT",
    "INVALID_RESULT",
    "INVALID_NUMERIC_RESULT",
    "UNSUITABLE_REGION",
    "UNSUITABLE_SLOPE",
    "OUTSIDE_SAMPLE",
    "OUTSIDE_FACTOR_TABLE",
    "NON_MONOTONIC",
    "RFFE_INPUT_UNAVAILABLE",
    "RFFE_NOT_IMPORTED",
}
Cell = str | int | float | bool | None
Row = dict[str, str]


@dataclass(frozen=True)
class Sheet:
    """A fixed heading, ordered columns and typed source snapshots."""

    name: str
    note: str
    columns: tuple[str, ...]
    rows: tuple[tuple[Cell, ...], ...]


@dataclass(frozen=True)
class Report:
    """Hold ordered review sheets, source manifest and artifact digests, and flow status counts."""

    sheets: tuple[Sheet, ...]
    manifest_sha256: str
    comparison_sha256: str | None
    source_hashes: dict[str, str]
    status_counts: dict[str, int]


def sha(data: bytes) -> str:
    """Fingerprint the exact bytes of a reporting artifact.

    Parameters
    ----------
    data : bytes
        Original artifact contents.

    Returns
    -------
    str
        Lowercase 64-character SHA-256 digest.
    """
    return hashlib.sha256(data).hexdigest()


def obj(value: object, label: str) -> dict[str, object]:
    """Require a JSON object at the current validation site.

    Parameters
    ----------
    value : object
        Decoded JSON value.
    label : str
        Context used in the validation error.

    Returns
    -------
    dict of str to object
        The supplied dictionary.

    Raises
    ------
    ValueError
        Value is not a dictionary.
    """
    if not isinstance(value, dict):
        msg = f"{label}: expected JSON object"
        raise ValueError(msg)
    return cast(dict[str, object], value)


def decode_json(data: bytes) -> object:
    """Decode reporting JSON with unique keys.

    Parameters
    ----------
    data : bytes
        Original JSON bytes.

    Returns
    -------
    object
        Decoded JSON value.

    Raises
    ------
    ValueError
        Invalid encoding or JSON, duplicate keys, or nonfinite JSON constants.
    """

    def unique(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in pairs:
            if key in result:
                msg = f"duplicate JSON key: {key}"
                raise ValueError(msg)
            result[key] = value
        return result

    def reject(value: str) -> object:
        msg = f"non-finite JSON token: {value}"
        raise ValueError(msg)

    return json.loads(data, object_pairs_hook=unique, parse_constant=reject)


def valid_hash(value: object) -> str:
    """Require a lowercase SHA-256 digest from a manifest.

    Parameters
    ----------
    value : object
        Digest field from the manifest.

    Returns
    -------
    str
        Verified digest spelling, consisting of 64 lowercase hexadecimal
        characters.

    Raises
    ------
    ValueError
        Digest is missing or has the wrong format.
    """
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
        msg = "missing or invalid SHA-256"
        raise ValueError(msg)
    return value


def read_bound(
    directory: Path, manifest_name: str, names: tuple[str, ...]
) -> tuple[dict[str, object], str, dict[str, bytes]]:
    """Read exact artifact bytes and verify their manifest digests.

    Parameters
    ----------
    directory : pathlib.Path
        Directory containing the frozen manifest and its output files.
    manifest_name : str
        Manifest filename relative to the directory.
    names : tuple of str
        Complete expected set of artifact filenames relative to the directory.

    Returns
    -------
    tuple
        Decoded manifest, SHA-256 of its original bytes, and artifact bytes
        keyed by filename.

    Raises
    ------
    ValueError
        Invalid manifest, unexpected output set, or absent or mismatched
        artifact digests.
    OSError
        Required manifest or artifact cannot be read.
    """
    raw = (directory / manifest_name).read_bytes()
    manifest = obj(decode_json(raw), manifest_name)
    hashes = obj(manifest.get("outputs"), "outputs")
    if set(hashes) != set(names):
        msg = f"{manifest_name}: unsupported output set"
        raise ValueError(msg)
    data = {name: (directory / name).read_bytes() for name in names}
    for name, content in data.items():
        if sha(content) != valid_hash(hashes[name]):
            msg = f"hash mismatch: {name}"
            raise ValueError(msg)
    return manifest, sha(raw), data


def rows_from(data: bytes, fields: tuple[str, ...]) -> list[Row]:
    """Read source rows against an exact CSV column set.

    Parameters
    ----------
    data : bytes
        UTF-8 CSV with an optional BOM.
    fields : tuple of str
        Required set of distinct header names. Source column order may vary.

    Returns
    -------
    list of dict
        String-valued rows in source record order. Empty cells remain empty
        strings.

    Raises
    ------
    ValueError
        Invalid UTF-8, unexpected headers or ragged records.
    csv.Error
        CSV syntax fails strict parsing.
    """
    reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True)
    if not reader.fieldnames or len(reader.fieldnames) != len(fields) or set(reader.fieldnames) != set(fields):
        msg = f"unsupported CSV schema; expected {fields}"
        raise ValueError(msg)
    rows: list[Row] = []
    for row in reader:
        if None in row or any(v is None for v in row.values()):
            msg = f"ragged CSV record {reader.line_num}"
            raise ValueError(msg)
        rows.append(row)
    return rows


def number(value: str, name: str, *, optional: bool = False) -> float | None:
    """Read a finite numeric field.

    Parameters
    ----------
    value : str
        Source field in its original units.
    name : str
        Field label for diagnostics.
    optional : bool, optional
        Map an empty string to None if true.

    Returns
    -------
    float or None
        Numeric value in its source units, or None for an empty optional field.
        A numeric zero is retained.

    Raises
    ------
    ValueError
        Value is invalid or nonfinite.
    """
    if not value and optional:
        return None
    try:
        x = float(value)
    except ValueError as exc:
        msg = f"invalid {name}: {value!r}"
        raise ValueError(msg) from exc
    if not isfinite(x):
        msg = f"non-finite {name}"
        raise ValueError(msg)
    return x


def raw_number(value: str, name: str) -> Cell:
    """Keep invalid numeric catchment attributes visible for review.

    Parameters
    ----------
    value : str
        Catchment input text in the field's declared units.
    name : str
        Field label for numeric validation.

    Returns
    -------
    float, str or None
        Finite numeric value when available, original text when invalid, or
        None when the field is empty.

    Examples
    --------
    >>> [raw_number(value, "area_km2") for value in ("", "0", "unknown")]
    [None, 0.0, 'unknown']
    """
    try:
        return number(value, name, optional=True)
    except ValueError:
        return value


def text_cell(value: str) -> Cell:
    """Convert an empty source field to a blank report cell.

    Parameters
    ----------
    value : str
        Source text.

    Returns
    -------
    str or None
        Original text when nonempty, otherwise None.
    """
    return value or None


def tab(name: str, note: str, columns: tuple[str, ...], rows: list[tuple[Cell, ...]]) -> Sheet:
    """Package ordered report rows for display.

    Parameters
    ----------
    name : str
        Display title of the sheet.
    note : str
        Sheet-specific provenance and interpretation.
    columns : tuple of str
        Column labels in display order.
    rows : list of tuple
        Rows in display order with values aligned to the columns.

    Returns
    -------
    Sheet
        Sheet with the supplied headings and rows stored as tuples.
    """
    return Sheet(name, note, columns, tuple(rows))


def flatten(value: object, prefix: str = "") -> list[tuple[str, Cell]]:
    """Flatten a decoded source tree into JSON-pointer rows.

    Parameters
    ----------
    value : object
        Decoded JSON array, object or scalar to retain in the report.
    prefix : str, optional
        Parent JSON pointer. An empty string denotes the root.

    Returns
    -------
    list of tuple
        JSON pointer and scalar value pairs in source order. Empty arrays
        and objects are represented as the strings "[]" and "{}".

    Raises
    ------
    ValueError
        A value is outside the supported JSON scalar types or is a
        nonfinite float.

    Examples
    --------
    >>> flatten({"a/b": [0, None], "~": {}})
    [('/a~1b/0', 0), ('/a~1b/1', None), ('/~0', '{}')]
    """
    if isinstance(value, dict):
        mapping = cast(dict[str, object], value)
        if not mapping:
            return [(prefix, "{}")]
        return [
            item
            for k, v in mapping.items()
            for item in flatten(v, prefix + "/" + k.replace("~", "~0").replace("/", "~1"))
        ]
    if isinstance(value, list):
        if not value:
            return [(prefix, "[]")]
        return [item for i, v in enumerate(cast(list[object], value)) for item in flatten(v, f"{prefix}/{i}")]
    if value is None or isinstance(value, (str, bool, int)):
        return [(prefix, value)]
    if isinstance(value, float) and isfinite(value):
        return [(prefix, value)]
    msg = f"unsupported JSON scalar: {prefix}"
    raise ValueError(msg)


def check_counts(manifest: dict[str, object], rows: list[Row], status: str) -> dict[str, int]:
    """Reconcile manifest row and status counts against the artifact.

    Parameters
    ----------
    manifest : dict of str to object
        Decoded manifest containing row and status counts.
    rows : list of dict
        Parsed artifact rows.
    status : str
        Name of the status column to tally.

    Returns
    -------
    dict of str to int
        Observed counts by exact status value.

    Raises
    ------
    ValueError
        Manifest row count or status counts differ from the artifact.
    """
    counts = dict(Counter(row[status] for row in rows))
    if manifest.get("rows") != len(rows) or manifest.get("status_counts") != counts:
        msg = "manifest row/status counts do not match records"
        raise ValueError(msg)
    return counts


def flow_number(row: Row, field: str) -> float | None:
    """Read an optional positive peak discharge or interval endpoint.

    Parameters
    ----------
    row : dict of str to str
        Source row containing the flow field.
    field : str
        Name of the field in m³/s.

    Returns
    -------
    float or None
        Positive finite discharge in m³/s, or None for an empty field.

    Raises
    ------
    ValueError
        Field is nonnumeric, nonfinite, zero or negative.
    """
    value = number(row[field], field, optional=True)
    if value is not None and value <= 0:
        msg = f"non-positive {field}"
        raise ValueError(msg)
    return value


def check_flows(rows: list[Row], ids: list[str]) -> dict[tuple[str, str, int], tuple[int, Row]]:  # noqa: C901 - retain the benchmarked validation and calculation order
    """Validate and index the frozen flow rows by catchment, method and event.

    Parameters
    ----------
    rows : list of dict
        Rows in source CSV order, with all flow-schema fields. Flow and
        interval endpoints are in m³/s and probability fields are percentages.
    ids : list of str
        Catchment identifiers present in the frozen run.

    Returns
    -------
    dict
        Keys are (catchment ID, method ID, event). The event is source ARI
        in years for Flavell and annual AEP in percent for RFFE. Values
        contain a one-based source record number and the original row.

    Raises
    ------
    ValueError
        Unknown identity or event, mismatched convention or source, inconsistent
        Flavell annual percentages for one source ARI, invalid status or numeric
        result, missing reason, invalid interval, or incomplete or duplicate grid.

    Notes
    -----
    The required event grids use 2, 5, 10, 20, 50 and 100 years for
    Flavell and 50, 20, 10, 5, 2 and 1 percent annual AEP for RFFE.
    Flavell retains source partial-series ARI, nominal reciprocal labels and
    separate annual percentages on the assumed Poisson basis. Missing events
    require explicit blocked rows and empty flows. Only RFFE rows may carry
    paired interval endpoints, which must enclose the reported value.
    """
    index: dict[tuple[str, str, int], tuple[int, Row]] = {}
    for n, row in enumerate(rows, 1):
        cid, method, status = row["catchment_id"], row["method"], row["status"]
        if cid not in ids or method not in METHODS or status not in RESULT_STATUSES | BLOCKED_STATUSES:
            msg = "unknown catchment, method or status"
            raise ValueError(msg)
        nominal = number(row["nominal_aep_percent"], "nominal AEP")
        annual = number(row["aep_percent"], "annual AEP")
        if nominal is None or nominal not in AEPS or annual is None or not 0 < annual <= 100:
            msg = "unsupported event/AEP"
            raise ValueError(msg)
        if method == "ARR_RFFE":
            event = int(nominal)
            if row["source_ari_years"] or annual != nominal or row["aep_convention"] != RFFE_BASIS:
                msg = "RFFE event basis mismatch"
                raise ValueError(msg)
            if status not in {"RFFE_INPUT_UNAVAILABLE", "RFFE_NOT_IMPORTED", "EXTERNAL_RESULT_REVIEW"}:
                msg = "RFFE status mismatch"
                raise ValueError(msg)
        else:
            ari = number(row["source_ari_years"], "source ARI")
            if ari is None or ari not in ARIS or row["aep_convention"] != ARI_BASIS or row["source"] != SOURCE:
                msg = "Flavell event basis/source mismatch"
                raise ValueError(msg)
            event = int(ari)
            if nominal != AEPS[ARIS.index(event)] or annual == nominal or row["request_id"]:
                msg = "Flavell nominal event mismatch"
                raise ValueError(msg)
            if status in {"RFFE_INPUT_UNAVAILABLE", "RFFE_NOT_IMPORTED", "EXTERNAL_RESULT_REVIEW"}:
                msg = "Flavell status mismatch"
                raise ValueError(msg)
        key = cid, method, event
        if key in index:
            msg = f"duplicate event: {key}"
            raise ValueError(msg)
        value, lo, hi = (flow_number(row, field) for field in ("flow_m3s", "lower_m3s", "upper_m3s"))
        if (status in RESULT_STATUSES) != (value is not None):
            msg = "flow/status mismatch"
            raise ValueError(msg)
        if (lo is None) != (hi is None) or (lo is not None and (hi is None or value is None or not lo <= value <= hi)):
            msg = "invalid uncertainty bounds"
            raise ValueError(msg)
        if method != "ARR_RFFE" and lo is not None:
            msg = "unexpected Flavell bounds"
            raise ValueError(msg)
        if status in BLOCKED_STATUSES and not row["reason"]:
            msg = "blocked flow lacks reason"
            raise ValueError(msg)
        if not row["source"]:
            msg = "missing flow source"
            raise ValueError(msg)
        index[key] = n, row
    expected = {(cid, m, e) for cid in ids for m in METHODS for e in (AEPS if m == "ARR_RFFE" else ARIS)}
    if set(index) != expected:
        msg = "incomplete event grid; missing events must be explicit source rows"
        raise ValueError(msg)
    for ari in ARIS:
        if (
            len(
                {
                    number(index[cid, method, ari][1]["aep_percent"], "annual AEP")
                    for cid in ids
                    for method in METHODS[:2]
                }
            )
            != 1
        ):
            msg = "inconsistent Flavell annual AEP for identical source ARI"
            raise ValueError(msg)
    return index


def source_text_matches(raw: object, csv_value: str) -> bool:
    """Match source text against the original CSV escaping convention.

    Parameters
    ----------
    raw : object
        Original decoded trace value.
    csv_value : str
        Corresponding CSV field.

    Returns
    -------
    bool
        True for identical strings or when the CSV has the original
        formula-like string prefixed with a literal apostrophe.
    """
    return isinstance(raw, str) and (
        raw == csv_value or (raw.lstrip().startswith(("=", "+", "-", "@")) and "'" + raw == csv_value)
    )


def trace_sheet(data: bytes, catchments: list[Row], index: dict[tuple[str, str, int], tuple[int, Row]]) -> Sheet:  # noqa: C901 - retain the benchmarked validation and calculation order
    """Reconcile the frozen Flavell calculation trace with source rows.

    Parameters
    ----------
    data : bytes
        JSON array of source trace records.
    catchments : list of dict
        Original catchment rows keyed within this function by catchment ID.
    index : dict
        Flow index from `check_flows`, keyed by catchment, method and event.

    Returns
    -------
    Sheet
        Calculation Trace rows in source record order. Each row carries the
        one-based JSON record number, catchment, method, JSON pointer,
        source value and the displayed value type.

    Raises
    ------
    ValueError
        Invalid trace structure, source, input, provenance text, flow (m³/s),
    status, reason or warning, or missing or duplicate traces for a
    catchment and method pair.
    """
    by_id = {row["catchment_id"]: row for row in catchments}
    ids = list(by_id)
    records = decode_json(data)
    if not isinstance(records, list):
        msg = "calculation trace must be an array"
        raise ValueError(msg)
    present: set[tuple[str, str]] = set()
    output: list[tuple[Cell, ...]] = []
    for i, raw in enumerate(cast(list[object], records), 1):
        record = obj(raw, "trace")
        cid, method = record.get("catchment_id"), record.get("method")
        if not isinstance(cid, str) or not isinstance(method, str) or cid not in ids or method not in METHODS[:2]:
            msg = "unknown trace identity"
            raise ValueError(msg)
        if (cid, method) in present:
            msg = "duplicate trace key"
            raise ValueError(msg)
        present.add((cid, method))
        trace_input = obj(record.get("input"), "trace input")
        if set(trace_input) != set(CATCHMENT_FIELDS) or any(
            not source_text_matches(trace_input[field], by_id[cid][field]) for field in CATCHMENT_FIELDS
        ):
            msg = "trace/catchment input mismatch"
            raise ValueError(msg)
        warnings = record.get("warnings")
        if not isinstance(warnings, list) or not all(isinstance(w, str) for w in cast(list[object], warnings)):
            msg = "invalid trace warning list"
            raise ValueError(msg)
        warning_text = " | ".join(cast(list[str], warnings))
        blocked = obj(record.get("blocked_events"), "blocked events")
        flows = obj(record.get("flows_m3s_by_ari"), "trace flows")
        if set(flows) - {str(a) for a in ARIS} or record.get("source") != SOURCE:
            msg = "unsupported trace event/source"
            raise ValueError(msg)
        for ari in ARIS:
            row = index[cid, method, ari][1]
            trace_value = flows.get(str(ari))
            if isinstance(trace_value, bool) or trace_value != flow_number(row, "flow_m3s"):
                msg = "flow/trace mismatch"
                raise ValueError(msg)
            status, reason = record.get("status"), record.get("reason")
            if row["status"] == "OUTSIDE_FACTOR_TABLE" and flows and str(ari) in blocked and trace_value is None:
                status, reason = "OUTSIDE_FACTOR_TABLE", blocked[str(ari)]
            if row["status"] != status or not source_text_matches(reason, row["reason"]):
                msg = "flow/trace status or reason mismatch"
                raise ValueError(msg)
            if not source_text_matches(warning_text, row["warnings"]):
                msg = "flow/trace warning mismatch"
                raise ValueError(msg)
        for path, value in flatten(record):
            output.append((i, cid, method, path, value, type(value).__name__))
    if present != {(cid, m) for cid in ids for m in METHODS[:2]}:
        msg = "incomplete calculation traces"
        raise ValueError(msg)
    return tab(
        "Calculation Trace",
        "Calculation records JSON; one-based record number and JSON pointer; raw inputs and intermediates.",
        ("source_trace_record", "catchment_id", "method", "json_pointer", "value", "value_type"),
        output,
    )


METHOD_LABELS = {
    METHODS[0]: "Flavell (2000)",
    METHODS[1]: "Flavell (2006)",
    METHODS[2]: "RFFE",
    COMPARISON: "RFFP max (diagnostic)",
}

# Explicit display labels, without changing the source status codes.
STATUS_LABELS = {
    "CALCULATED_REVIEW": "Calculated; review",
    "EXTRAPOLATED_REVIEW": "Extrapolated; review",
    "EXTERNAL_RESULT_REVIEW": "Imported; review",
    "DIAGNOSTIC_REVIEW": "Diagnostic only",
    "MISSING_INPUT": "Missing input",
    "INVALID_INPUT": "Invalid input",
    "INVALID_RESULT": "Invalid result",
    "INVALID_NUMERIC_RESULT": "Invalid numeric result",
    "UNSUITABLE_REGION": "Unsuitable region",
    "UNSUITABLE_SLOPE": "Unsuitable slope",
    "OUTSIDE_SAMPLE": "Outside sample",
    "OUTSIDE_FACTOR_TABLE": "Outside factor table",
    "NON_MONOTONIC": "Non-monotonic results",
    "RFFE_INPUT_UNAVAILABLE": "RFFE input unavailable",
    "RFFE_NOT_IMPORTED": "RFFE not imported",
    "UNAVAILABLE": "Unavailable",
    "READY_FOR_REVIEW": "Ready for review",
}


def summary_review(values: tuple[Cell, ...], statuses: tuple[str, ...], warning: bool) -> str:
    """Summarize event availability and source statuses in one review cell.

    Parameters
    ----------
    values : tuple
        Event values. None marks an unavailable result.
    statuses : tuple of str
        Source status for each event, in display order.
    warning : bool
        Whether to direct the reader to the source warnings.

    Returns
    -------
    str
        Availability and distinct status labels in first-seen order, with a
        warning pointer when needed.
    """
    available = sum(v is not None for v in values)
    labels = list(dict.fromkeys(STATUS_LABELS.get(status, status) for status in statuses))
    if available == len(values):
        summary_text = "; ".join(labels)
    elif available == 0:
        summary_text = "No results: " + "; ".join(labels)
    else:
        summary_text = f"{available}/{len(values)} available: " + "; ".join(labels)
    if warning:
        summary_text += "; see warnings"
    return summary_text


def summary(
    ids: list[str],
    index: dict[tuple[str, str, int], tuple[int, Row]],
    *,
    rffe: bool,
    comparison: Sheet | None = None,
) -> Sheet:
    """Arrange validated flows by catchment, method and original event convention.

    Parameters
    ----------
    ids : list of str
        Catchment identifiers in desired display order.
    index : dict
        Flow index from `check_flows`, keyed by catchment, method and event.
    rffe : bool
        Display RFFE annual AEP percentages when true. Otherwise display
        Flavell source ARIs in years.
    comparison : Sheet, optional
        Verified RFFP Max audit sheet for inclusion with the Flavell summary.

    Returns
    -------
    Sheet
        One row per catchment and selected method in display order, with
        events in fixed source order, peak flows in m³/s, blank unavailable
        values, statuses and one-based source record pointers.
    """
    events = AEPS if rffe else ARIS
    methods = METHODS[2:] if rffe else METHODS[:2]
    output: list[tuple[Cell, ...]] = []
    comp_index: dict[tuple[Cell, Cell], dict[str, Cell]] = {}
    if comparison is not None:
        for record in comparison.rows:
            data = dict(zip(comparison.columns, record, strict=True))
            comp_index[data["catchment_id"], data["source_ari_years"]] = data
    for cid in ids:
        for method in methods:
            children = [index[cid, method, e] for e in events]
            values = tuple(flow_number(row, "flow_m3s") for _, row in children)
            statuses = tuple(row["status"] for _, row in children)
            output.append(
                (
                    cid,
                    method,
                    *values,
                    summary_review(values, statuses, any(row["warnings"] for _, row in children)),
                    *statuses,
                    "Flows",
                    ", ".join(str(n) for n, _ in children),
                )
            )
        if comparison is not None:
            comparisons = [comp_index[cid, e] for e in events]
            values = tuple(row["combined_flow_m3s"] for row in comparisons)
            statuses = tuple(str(row["comparison_status"]) for row in comparisons)
            output.append(
                (
                    cid,
                    COMPARISON,
                    *values,
                    summary_review(values, statuses, True),
                    *statuses,
                    "Optional RFFP Max",
                    ", ".join(str(row["source_csv_record"]) for row in comparisons),
                )
            )
    suffix = "annual_AEP_pct" if rffe else "source_ARI_yr"
    return tab(
        "RFFE Summary" if rffe else "Flavell Summary",
        "Annual AEP (%). Peak flow (m³/s). Review only. Blank = unavailable. Expand + for audit details."
        if rffe
        else "Source ARI (years), NOT exact annual AEP. Peak flow (m³/s). Review only. Blank = unavailable. RFFP max is diagnostic only. Expand + for audit.",
        (
            "catchment_id",
            "method",
            *(f"Q_{e}_{suffix}_m3s" for e in events),
            "summary_review",
            *(f"status_{e}_{suffix}" for e in events),
            "source_table",
            "flow_csv_records",
        ),
        output,
    )


def comparison_tab(  # noqa: C901 - retain the benchmarked validation and calculation order
    directory: Path,
    source_manifest: dict[str, object],
    source_sha: str,
    index: dict[tuple[str, str, int], tuple[int, Row]],
) -> tuple[Sheet, dict[str, object], str]:
    """Validate and present a frozen Pilbara RFFP maximum comparison.

    Parameters
    ----------
    directory : pathlib.Path
        Directory with the comparison manifest and bound CSV.
    source_manifest : dict of str to object
        Decoded regional run manifest to which the comparison must bind.
    source_sha : str
        Digest of the original regional run manifest bytes.
    index : dict
        Validated source flow index keyed by catchment, Flavell method and
        source ARI in years.

    Returns
    -------
    tuple
        Optional RFFP Max audit sheet, decoded comparison manifest and
        SHA-256 of the manifest bytes. Each sheet row retains the one-based
        comparison record number, source child pointers, probability basis,
        statuses and reported discharges in m³/s.

    Raises
    ------
    ValueError
        Unsupported schema or version, mismatched run or child provenance,
        inconsistent events or statuses, or invalid controller or discharge.
    OSError
        The comparison manifest or artifact cannot be read.

    Notes
    -----
    The report verifies the declared controller and its relation to the
    stored child discharges. The original comparison workflow evaluates
    the maximum rule. The maximum is a diagnostic workbook convention.
    """
    name = "pilbara_rffp_comparison.csv"
    manifest, comparison_sha, files = read_bound(directory, "comparison_manifest.json", (name,))
    if (
        manifest.get("comparison_version") != VERSION
        or manifest.get("comparison") != COMPARISON
        or manifest.get("source_workflow_version") != VERSION
        or manifest.get("engineering_status") != "INPUT_ENGINEERING_REVIEW_UNVERIFIED"
        or manifest.get("units") != "m3/s"
        or manifest.get("source_manifest_sha256") != source_sha
        or manifest.get("source_output_hashes") != source_manifest.get("outputs")
        or manifest.get("source_input_sha256") != source_manifest.get("input_sha256")
        or manifest.get("source_allow_extrapolation") != source_manifest.get("allow_extrapolation")
    ):
        msg = "unsupported or mismatched comparison manifest"
        raise ValueError(msg)
    rows = rows_from(files[name], COMPARISON_FIELDS)
    check_counts(manifest, rows, "comparison_status")
    seen: set[tuple[str, int]] = set()
    output: list[tuple[Cell, ...]] = []
    numeric_fields = {
        "source_ari_years",
        "nominal_aep_percent",
        "aep_percent",
        "flow_2000_m3s",
        "flow_2006_m3s",
        "combined_flow_m3s",
        "source_row_2000",
        "source_row_2006",
    }
    for n, row in enumerate(rows, 1):
        cid = row["catchment_id"]
        ari = number(row["source_ari_years"], "ARI")
        if ari is None or ari not in ARIS or row["comparison"] != COMPARISON or row["aep_convention"] != ARI_BASIS:
            msg = "unsupported comparison event"
            raise ValueError(msg)
        e = int(ari)
        if (cid, e) in seen or (cid, METHODS[0], e) not in index:
            msg = "duplicate or unknown comparison identity"
            raise ValueError(msg)
        seen.add((cid, e))
        if (
            row["source_manifest_sha256"] != source_sha
            or row["source_flow_csv_sha256"] != obj(source_manifest["outputs"], "outputs")["flow_comparison.csv"]
            or row["input_sha256"] != source_manifest["input_sha256"]
            or row["engineering_status"] != "INPUT_ENGINEERING_REVIEW_UNVERIFIED"
        ):
            msg = "comparison row provenance mismatch"
            raise ValueError(msg)
        if number(row["nominal_aep_percent"], "nominal AEP") != AEPS[ARIS.index(e)]:
            msg = "comparison nominal event mismatch"
            raise ValueError(msg)
        for suffix, method in zip(("2000", "2006"), METHODS[:2], strict=True):
            child_number, child = index[cid, method, e]
            if number(row[f"source_row_{suffix}"], "child record") != child_number:
                msg = "comparison child pointer mismatch"
                raise ValueError(msg)
            if any(row[f"{field}_{suffix}"] != child[field] for field in ("status", "reason", "warnings")):
                msg = "comparison child metadata mismatch"
                raise ValueError(msg)
            value = flow_number(row, f"flow_{suffix}_m3s")
            if value is not None and (
                value != flow_number(child, "flow_m3s") or child["status"] != "CALCULATED_REVIEW"
            ):
                msg = "comparison child flow mismatch"
                raise ValueError(msg)
        selected = flow_number(row, "combined_flow_m3s")
        status = row["comparison_status"]
        if status not in {"UNAVAILABLE", "DIAGNOSTIC_REVIEW"} or (selected is not None) != (
            status == "DIAGNOSTIC_REVIEW"
        ):
            msg = "comparison status/flow mismatch"
            raise ValueError(msg)
        if status == "UNAVAILABLE" and (not row["reason"] or row["controlling_method"]):
            msg = "unavailable comparison missing reason or unexpected controller"
            raise ValueError(msg)
        if status == "DIAGNOSTIC_REVIEW":
            if (
                row["controlling_method"] not in {*METHODS[:2], "BOTH"}
                or not row["flow_2000_m3s"]
                or not row["flow_2006_m3s"]
            ):
                msg = "comparison lacks eligible child/controller"
                raise ValueError(msg)
            if number(row["aep_percent"], "comparison AEP") != number(
                index[cid, METHODS[0], e][1]["aep_percent"], "source AEP"
            ):
                msg = "comparison annual AEP mismatch"
                raise ValueError(msg)
            # Check the declared controller pointer, not the maximum rule (owned by PR #19).
            controlled = ("2000", "2006") if row["controlling_method"] == "BOTH" else (row["controlling_method"][-4:],)
            if any(selected != flow_number(row, f"flow_{suffix}_m3s") for suffix in controlled):
                msg = "comparison declared controller/value mismatch"
                raise ValueError(msg)
        output.append(
            (
                n,
                *(
                    number(row[f], f, optional=True) if f in numeric_fields else text_cell(row[f])
                    for f in COMPARISON_FIELDS
                ),
            )
        )
    if seen != {(cid, event) for cid, method, event in index if method == METHODS[0]}:
        msg = "incomplete comparison grid"
        raise ValueError(msg)
    return (
        tab(
            "Optional RFFP Max",
            "Copied diagnostic workbook convention only; NOT a published method or design selection.",
            ("source_csv_record", *COMPARISON_FIELDS),
            output,
        ),
        manifest,
        comparison_sha,
    )


def prepare(source: Path, comparison: Path | None = None) -> Report:  # noqa: C901 - retain the benchmarked validation and calculation order
    """Read a frozen regional run into an auditable review report.

    Parameters
    ----------
    source : pathlib.Path
        Run directory with `run_manifest.json` and its exact frozen CSV/JSON
        files for catchments, flows, calculation traces and RFFE handoff.
    comparison : pathlib.Path, optional
        Directory with the optional Pilbara RFFP diagnostic comparison from
        the same source run.

    Returns
    -------
    Report
        Ordered summary and audit sheets, run and optional comparison manifest
        digests, source artifact digests and counts by flow status. The sheets
        preserve source record pointers and unavailable flows appear blank.

    Raises
    ------
    ValueError
        Unsupported or invalid schemas, provenance mismatches, missing or
        duplicate catchments or events, inconsistent trace or status metadata,
        or invalid flow values or RFFE request bindings.
    OSError
        A required artifact cannot be read.

    Notes
    -----
    The report presents frozen results in m³/s. Flavell events retain source
    partial-series ARI in years and RFFE retains reviewed annual AEP in percent.
    Matching nominal labels carry distinct probability bases. Artifact and
    schema checks support review, and engineering acceptance remains separate.
    This function reads local files only and returns workbook data in memory.

    References
    ----------
    Flavell (2012), doi:10.7158/W11-865.2012.16.1. See the regional hydrology
    batch and reporting guide in docs/REGIONAL_HYDROLOGY.md.
    """
    manifest, manifest_sha, files = read_bound(source, "run_manifest.json", FILES)
    if (
        manifest.get("workflow_version") != VERSION
        or manifest.get("engineering_status") != SOURCE_STATUS
        or manifest.get("source_reference") != SOURCE
        or not isinstance(manifest.get("allow_extrapolation"), bool)
    ):
        msg = "unsupported run manifest version or source"
        raise ValueError(msg)
    valid_hash(manifest.get("input_sha256"))
    if manifest.get("rffe_import_sha256") is not None:
        valid_hash(manifest["rffe_import_sha256"])
    catchments = rows_from(files["catchments.csv"], CATCHMENT_FIELDS)
    ids = [r["catchment_id"] for r in catchments]
    if (
        not ids
        or any(not cid for cid in ids)
        or len({cid.casefold() for cid in ids}) != len(ids)
        or manifest.get("catchments") != len(ids)
    ):
        msg = "missing, duplicate or inconsistent catchment identities"
        raise ValueError(msg)
    flows = rows_from(files["flow_comparison.csv"], FLOW_FIELDS)
    counts = check_counts(manifest, flows, "status")
    index = check_flows(flows, ids)
    flow_numeric = {"source_ari_years", "nominal_aep_percent", "aep_percent", "flow_m3s", "lower_m3s", "upper_m3s"}
    catch_numeric = {f for f in CATCHMENT_FIELDS if f.endswith(("_km2", "_deg", "_km", "_m_per_km", "_mm"))}
    notes: list[tuple[Cell, ...]] = [
        ("Engineering status", REPORT_STATUS),
        (
            "Start here",
            "Flavell Summary and RFFE Summary show peak flows and one review column. Catchments lists core input attributes.",
        ),
        ("Probability basis", "Flavell source ARI and RFFE annual AEP are not exact equivalents."),
        ("Missing values", "Amber blank flow cells mean unavailable, not zero. See status/reason in Flows."),
        (
            "Audit detail",
            "Use the + outline above grouped columns to expand original event statuses, sources and record IDs. All worksheets remain visible.",
        ),
        (
            "Traceability",
            "CSV record numbers are one-based, header excluded; JSON record numbers are one-based. Source files retain exact method and status codes.",
        ),
        ("Authority", "Frozen CSV/JSON and source manifests are authoritative; Excel is presentation only."),
        (
            "Comparison",
            "Optional maximum not supplied"
            if comparison is None
            else "Supplied diagnostic comparison only; no design recommendation.",
        ),
        (
            "Source verification",
            "Artifact SHA-256, supported schema, identities, rows and statuses checked. Not engineering acceptance.",
        ),
        ("Catchments", len(ids)),
        ("Flow rows", len(flows)),
    ]
    notes.extend(
        (f"Flow status: {STATUS_LABELS.get(status, status)}", count) for status, count in sorted(counts.items())
    )
    notes.extend(
        (
            f"Rows with warnings: {METHOD_LABELS[method]}",
            sum(bool(r["warnings"]) for r in flows if r["method"] == method),
        )
        for method in METHODS
    )
    sheets = [
        summary(ids, index, rffe=False),
        summary(ids, index, rffe=True),
        tab(
            "Flows",
            "Peak flow and reported bounds in m3/s; AEP columns are percentages (0-100), not fractions. No recomputation.",
            ("source_csv_record", *FLOW_FIELDS),
            [
                (n, *(number(r[f], f, optional=True) if f in flow_numeric else text_cell(r[f]) for f in FLOW_FIELDS))
                for n, r in enumerate(flows, 1)
            ],
        ),
        tab(
            "Catchments",
            "Original input fields and provenance. Invalid numeric input text retained; review source status.",
            ("source_csv_record", *CATCHMENT_FIELDS),
            [
                (n, *(raw_number(r[f], f) if f in catch_numeric else text_cell(r[f]) for f in CATCHMENT_FIELDS))
                for n, r in enumerate(catchments, 1)
            ],
        ),
        trace_sheet(files["calculation_records.json"], catchments, index),
    ]
    request_fields = ("catchment_id", "request_id", "status", "reason")
    requests = rows_from(files["rffe_request_manifest.csv"], request_fields)
    if len(requests) != len(ids) or {r["catchment_id"] for r in requests} != set(ids):
        msg = "RFFE request manifest coverage mismatch"
        raise ValueError(msg)
    by_request = {r["catchment_id"]: r for r in requests}
    ready: set[str] = set()
    for cid, entry in by_request.items():
        if entry["status"] == "READY_FOR_REVIEW":
            valid_hash(entry["request_id"])
            if entry["reason"]:
                msg = "ready RFFE request has unexpected reason"
                raise ValueError(msg)
            ready.add(cid)
        elif entry["status"] != "UNAVAILABLE" or entry["request_id"] or not entry["reason"]:
            msg = "invalid RFFE request status"
            raise ValueError(msg)
    for r in flows:
        if r["method"] == "ARR_RFFE":
            entry = by_request[r["catchment_id"]]
            if r["request_id"] != entry["request_id"] or (
                (entry["status"] == "UNAVAILABLE") != (r["status"] == "RFFE_INPUT_UNAVAILABLE")
            ):
                msg = "RFFE request identity/status mismatch"
                raise ValueError(msg)
    rffe_inputs = rows_from(
        files["input_catchments.csv"], ("Catchment", "AreaKm2", "OutletX", "OutletY", "CentroidX", "CentroidY")
    )
    if len(rffe_inputs) != len(ready) or {r["Catchment"] for r in rffe_inputs} != ready:
        msg = "RFFE input coverage mismatch"
        raise ValueError(msg)
    templates = rows_from(
        files["rffe_review_template.csv"],
        ("catchment_id", "request_id", "aep_percent", "flow_m3s", "lower_m3s", "upper_m3s", "source"),
    )
    if (
        len(templates) != len(ready) * len(AEPS)
        or {(r["catchment_id"], r["aep_percent"]) for r in templates}
        != {(cid, str(aep)) for cid in ready for aep in AEPS}
        or any(
            r["request_id"] != by_request[r["catchment_id"]]["request_id"]
            or any(r[f] for f in ("flow_m3s", "lower_m3s", "upper_m3s", "source"))
            for r in templates
        )
    ):
        msg = "RFFE review template identity or coverage mismatch"
        raise ValueError(msg)
    sheets.append(
        tab(
            "RFFE Requests",
            "Request identifiers and reasons; no retrieval or independent service validation.",
            ("source_csv_record", *request_fields),
            [(n, *(text_cell(r[f]) for f in request_fields)) for n, r in enumerate(requests, 1)],
        )
    )
    provenance: list[tuple[Cell, ...]] = [
        ("run_manifest.json", "/sha256", manifest_sha),
        *(("run_manifest.json", key, value) for key, value in flatten(manifest)),
    ]
    comparison_sha = None
    if comparison is not None:
        compare, cm, comparison_sha = comparison_tab(comparison, manifest, manifest_sha, index)
        sheets[0] = summary(ids, index, rffe=False, comparison=compare)
        sheets.insert(4, compare)
        provenance.extend(
            [
                ("comparison_manifest.json", "/sha256", comparison_sha),
                *(("comparison_manifest.json", key, value) for key, value in flatten(cm)),
            ]
        )
    # The report opens directly on the compact peak-flow table.
    sheets.insert(2, tab("Review", REPORT_STATUS, ("item", "evidence_or_count"), notes))
    sheets.sort(
        key=lambda sheet: (
            "Flavell Summary",
            "RFFE Summary",
            "Review",
            "Catchments",
            "Flows",
            "Optional RFFP Max",
            "Calculation Trace",
            "RFFE Requests",
        ).index(sheet.name)
    )
    sheets.append(
        tab(
            "Provenance",
            "Manifest fields and source digests; retain original artifacts with the workbook.",
            ("manifest", "json_pointer", "value"),
            provenance,
        )
    )
    return Report(
        tuple(sheets), manifest_sha, comparison_sha, {name: sha(data) for name, data in files.items()}, counts
    )
