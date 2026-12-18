"""Export saved culvert scenario records as a readable engineering audit workbook."""

import hashlib
import json
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import cast

import pandas as pd

from ..excel_export import ExcelExporter


def _walk(value: object, path: str = "") -> Iterator[tuple[str, object]]:
    """Yield scalar fields without flattening away their original array positions."""
    if isinstance(value, dict):
        for key, child in cast("dict[str, object]", value).items():
            child_path = f"{path}.{key}" if path else key
            yield from _walk(child, child_path)
    elif isinstance(value, list):
        for index, child in enumerate(cast("list[object]", value)):
            yield from _walk(child, f"{path}[{index}]")
    else:
        yield path, value


def _safe_cell(value: object) -> object:
    """Prevent project-provided strings being interpreted as spreadsheet formulae."""
    if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
        return "'" + value
    return value


def _references(value: object, path: str = "") -> Iterator[tuple[str, dict[str, object]]]:
    if isinstance(value, dict):
        record = cast("dict[str, object]", value)
        if {"source_id", "publication", "edition", "locator", "applicability"} <= record.keys():
            yield path, record
        else:
            for key, child in record.items():
                yield from _references(child, f"{path}.{key}" if path else key)
    elif isinstance(value, list):
        for index, child in enumerate(cast("list[object]", value)):
            yield from _references(child, f"{path}[{index}]")


def _frame(rows: list[dict[str, object]], columns: Sequence[str]) -> pd.DataFrame:
    return pd.DataFrame([{key: _safe_cell(row.get(key)) for key in columns} for row in rows], columns=pd.Index(columns))


def export_scenario_audit_workbook(source: Path, target: Path) -> Path:
    """Export summary, trace, references and data dictionary from one saved JSON file.

    No hydraulics are rerun. The source JSON remains the authoritative complete
    record, and its SHA-256 identifies the exact results shown in the workbook.
    The shared exporter refuses to overwrite an existing workbook.
    """
    if target.suffix.lower() != ".xlsx":
        msg = "Audit workbook must have an .xlsx extension."
        raise ValueError(msg)
    payload = source.read_bytes()
    records: object = json.loads(payload)
    if not isinstance(records, list) or not all(isinstance(item, dict) for item in records):
        msg = "Scenario results must contain an array of objects."
        raise ValueError(msg)

    summary_columns = (
        "crossing",
        "alternative",
        "scenario",
        "aep_percent",
        "discharge_m3s",
        "headwater_elevation_m",
        "tailwater_elevation_m",
        "maximum_outlet_velocity_ms",
        "status",
    )
    summary: list[dict[str, object]] = []
    trace: list[dict[str, object]] = []
    references: list[dict[str, object]] = []
    links: list[dict[str, object]] = []
    identifiers: dict[str, int] = {}
    for result_id, record in enumerate(cast("list[dict[str, object]]", records), 1):
        summary.append({"result_id": result_id, **{key: record.get(key) for key in summary_columns}})
        for field, value in _walk(record):
            trace.append({"result_id": result_id, "field": field, "value": value})
        for field, reference in _references(record):
            canonical = json.dumps(reference, sort_keys=True)
            if canonical not in identifiers:
                identifiers[canonical] = len(identifiers) + 1
                references.append({"reference_id": identifiers[canonical], **reference})
            links.append({"result_id": result_id, "field": field, "reference_id": identifiers[canonical]})
    sheets = {
        "Summary": _frame(summary, ("result_id", *summary_columns)),
        "Calculation Trace": _frame(trace, ("result_id", "field", "value")),
        "Reference Links": _frame(links, ("result_id", "field", "reference_id")),
        "References": _frame(
            references,
            ("reference_id", "source_id", "publication", "edition", "locator", "url", "applicability", "notes"),
        ),
        "Run Metadata": _frame(
            [
                {"field": "saved_results_file", "value": str(source)},
                {"field": "saved_results_sha256", "value": hashlib.sha256(payload).hexdigest()},
            ],
            ("field", "value"),
        ),
    }
    ExcelExporter().export_dataframes(
        {"culvert_audit": {"dataframes": list(sheets.values()), "sheets": list(sheets)}},
        output_directory=target.parent,
        file_name=target.name,
        include_data_dictionary=True,
        data_dictionary_metadata={
            "Workflow": "Culvert scenario audit",
            "result_id": "One-based row number in the saved scenario results.",
            "field": "Path through the saved JSON, including zero-based array indices.",
            "reference_id": "Workbook-local identifier for a unique complete reference record.",
        },
    )
    return target
