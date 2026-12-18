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


def _metadata_rows(source: Path, payload: bytes) -> list[dict[str, object]]:
    digest = hashlib.sha256(payload).hexdigest()
    rows: list[dict[str, object]] = [
        {"field": "saved_results_file", "value": str(source)},
        {"field": "saved_results_sha256", "value": digest},
    ]
    manifest_path = source.with_name("scenario_manifest.json")
    if not manifest_path.is_file():
        return rows
    raw = manifest_path.read_bytes()
    decoded: object = json.loads(raw)
    if not isinstance(decoded, dict):
        msg = "Scenario manifest must be an object."
        raise ValueError(msg)
    manifest = cast("dict[str, object]", decoded)
    raw_outputs = manifest.get("output_sha256")
    if not isinstance(raw_outputs, dict):
        msg = "Scenario manifest is missing output checksums."
        raise ValueError(msg)
    outputs = cast("dict[str, object]", raw_outputs)
    if outputs.get(source.name) != digest:
        msg = "Saved scenario results do not match the run manifest."
        raise ValueError(msg)
    rows.append({"field": "run_manifest_sha256", "value": hashlib.sha256(raw).hexdigest()})
    rows.append({"field": "effective_project_sha256", "value": manifest.get("effective_project_sha256")})
    raw_software = manifest.get("software", {})
    if not isinstance(raw_software, dict):
        msg = "Scenario manifest software metadata must be an object."
        raise ValueError(msg)
    for name, version in cast("dict[str, object]", raw_software).items():
        rows.append({"field": name, "value": version})
    rows.extend(_artifact_metadata_rows(manifest.get("input_artifacts", [])))
    return rows


def _artifact_metadata_rows(artifacts: object) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    if not isinstance(artifacts, list):
        msg = "Scenario manifest input artifacts must be an array."
        raise ValueError(msg)
    for index, item in enumerate(cast("list[object]", artifacts), start=1):
        if not isinstance(item, dict):
            msg = "Scenario manifest input artifact must be an object."
            raise ValueError(msg)
        artifact = cast("dict[str, object]", item)
        for field in ("role", "path", "sha256", "byte_count"):
            rows.append({"field": f"input_{index}_{field}", "value": artifact.get(field)})
    return rows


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
    if not isinstance(records, list) or not all(isinstance(item, dict) for item in cast("list[object]", records)):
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
    parameters: list[dict[str, object]] = []
    inputs: list[dict[str, object]] = []
    notices: list[dict[str, object]] = []
    references: list[dict[str, object]] = []
    links: list[dict[str, object]] = []
    identifiers: dict[str, int] = {}
    for result_id, record in enumerate(cast("list[dict[str, object]]", records), 1):
        summary.append({"result_id": result_id, **{key: record.get(key) for key in summary_columns}})
        for field, value in _walk(record):
            row = {"result_id": result_id, "field": field, "value": value}
            trace.append(row)
            if field.startswith("crossing_definition.") or field in {
                "scenario_source",
                "scenario_notes",
                "aep_percent",
            }:
                inputs.append(row)
            if any(
                part in field
                for part in (
                    "adopted_roughness_",
                    "roughness_selection_basis",
                    "coefficient_selection",
                    "loss_selection",
                )
            ):
                parameters.append(row)
            if any(part in field for part in ("warnings[", "applicability_notices[", "roughness_notices[")):
                notices.append(row)
        for field, reference in _references(record):
            canonical = json.dumps(reference, sort_keys=True)
            if canonical not in identifiers:
                identifiers[canonical] = len(identifiers) + 1
                references.append({"reference_id": identifiers[canonical], **reference})
            links.append({"result_id": result_id, "field": field, "reference_id": identifiers[canonical]})
    sheets = {
        "Summary": _frame(summary, ("result_id", *summary_columns)),
        "Inputs": _frame(inputs, ("result_id", "field", "value")),
        "Adopted Parameters": _frame(parameters, ("result_id", "field", "value")),
        "Warnings and Applicability": _frame(notices, ("result_id", "field", "value")),
        "Calculation Trace": _frame(trace, ("result_id", "field", "value")),
        "Reference Links": _frame(links, ("result_id", "field", "reference_id")),
        "References": _frame(
            references,
            ("reference_id", "source_id", "publication", "edition", "locator", "url", "applicability", "notes"),
        ),
        "Run Metadata": _frame(_metadata_rows(source, payload), ("field", "value")),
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
