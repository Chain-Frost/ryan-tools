"""Read the integration inventory and held traces without promoting them to flows."""

from pathlib import Path
from typing import cast

from .report import Cell, Sheet, decode_json, obj, sha, valid_hash

INVENTORY_COLUMNS = ("method_family", "method", "status", "rainfall_basis", "reason")
HELD_COLUMNS = (
    "catchment_id",
    "method_family",
    "method",
    "source_event_kind",
    "source_event_value",
    "source_ari_years",
    "nominal_aep_percent",
    "aep_percent",
    "flow_m3s",
    "status",
    "reason",
    "warnings",
    "source",
    "source_trace_sha256",
    "source_trace_path",
    "source_trace_record",
)


def objects(value: object) -> list[dict[str, object]]:
    if not isinstance(value, list):
        msg = "Expected integration review records"
        raise ValueError(msg)
    return [obj(item, "integration record") for item in cast(list[object], value)]


def cell(value: object) -> Cell:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    msg = "Invalid integration review cell"
    raise ValueError(msg)


def review_sheets(path: Path, manifest_sha256: str) -> tuple[tuple[Sheet, ...], str]:  # noqa: C901 - retain the benchmarked validation and calculation order
    raw = path.read_bytes()
    payload = obj(decode_json(raw), "integration review")
    if (
        payload.get("schema") != "regional-common-results-v1"
        or payload.get("engineering_status") != "REVIEW_ONLY_NO_DESIGN_ACCEPTANCE"
        or payload.get("native_run_manifest_sha256") != manifest_sha256
    ):
        msg = "Integration review source binding mismatch"
        raise ValueError(msg)
    inventory = objects(payload.get("method_inventory"))
    methods: dict[str, str] = {}
    for row in inventory:
        if set(row) != set(INVENTORY_COLUMNS) or any(not isinstance(v, str) or not v for v in row.values()):
            msg = "Invalid method inventory"
            raise ValueError(msg)
        method = str(row["method"])
        status = str(row["status"])
        if method in methods or status not in {"HELD", "UNSUPPORTED", "REVIEW_CALCULATION", "REVIEW_IMPORT"}:
            msg = "Duplicate or invalid method inventory"
            raise ValueError(msg)
        methods[method] = status
    sheets = [
        Sheet(
            "Method inventory",
            "Requested methods; held or unsupported entries have no authorised numerical result.",
            INVENTORY_COLUMNS,
            tuple(tuple(cell(row[key]) for key in INVENTORY_COLUMNS) for row in inventory),
        )
    ]
    held = objects(payload.get("held_screening_records"))
    if held:
        rows: list[tuple[Cell, ...]] = []
        for index, row in enumerate(held, 1):
            method = str(row["method_id"])
            if methods.get(method) not in {"HELD", "UNSUPPORTED"} or any(
                row[key] is not None for key in ("annual_aep_percent", "peak_flow_m3s", "lower_m3s", "upper_m3s")
            ):
                msg = "Held review must not report a numerical result"
                raise ValueError(msg)
            relative = str(row["source_trace_path"])
            batch_record = row.get("source_trace_record")
            if relative == "arr1987_screening.json":
                if row["method_family"] != "arr1987" or type(batch_record) is not int or batch_record < 1:
                    msg = "Invalid ARR1987 batch record pointer"
                    raise ValueError(msg)
            elif relative != f"screening_traces/{index:04d}.json" or batch_record is not None:
                msg = "Invalid held review trace pointer"
                raise ValueError(msg)
            actual = path.parent / relative
            if actual.is_symlink() or sha(actual.read_bytes()) != valid_hash(row["source_trace_sha256"]):
                msg = "Held review trace hash mismatch"
                raise ValueError(msg)
            rows.append(
                (
                    cell(row["catchment_id"]),
                    cell(row["method_family"]),
                    method,
                    cell(row["source_event_kind"]),
                    cell(row["source_event_value"]),
                    cell(row["source_ari_years"]),
                    cell(row["nominal_aep_percent"]),
                    None,
                    None,
                    cell(row["status"]),
                    cell(row["reason"]),
                    cell(row["warnings"]),
                    cell(row["methodology_reference"]),
                    cell(row["source_trace_sha256"]),
                    relative,
                    cell(batch_record),
                )
            )
        sheets.append(
            Sheet(
                "Held screening",
                "Original source events; annual AEP and peak flow intentionally blank.",
                HELD_COLUMNS,
                tuple(rows),
            )
        )
    return tuple(sheets), sha(raw)
