"""Export saved culvert results as readable engineering audit workbooks."""

import hashlib
import json
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import cast

import pandas as pd

from ..excel_export import ExcelExporter
from .run_manifest import read_verified_manifest, workflow_outputs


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


def _metadata_rows(
    source: Path, payload: bytes, verification: tuple[dict[str, object], str] | None
) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = [
        {"field": "saved_results_file", "value": str(source)},
        {"field": "saved_results_sha256", "value": hashlib.sha256(payload).hexdigest()},
        {"field": "manifest_verified", "value": verification is not None},
    ]
    if verification is None:
        return rows
    manifest, manifest_digest = verification
    rows.append({"field": "run_manifest_sha256", "value": manifest_digest})
    rows.append({"field": "effective_project_sha256", "value": manifest.get("effective_project_sha256")})
    raw_software = manifest.get("software", {})
    if not isinstance(raw_software, dict):
        msg = "Run manifest software metadata must be an object."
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


_SCENARIO_COLUMNS = (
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
_SUMMARY_COLUMNS: dict[str, tuple[str, ...]] = {
    "scenario": _SCENARIO_COLUMNS,
    "design": ("candidate", "passed", "worst_status", "failure_reasons"),
    "rating": (
        "crossing",
        "discharge_m3s",
        "headwater_elevation_m",
        "tailwater_elevation_m",
        "outlet_velocity_ms",
        "control_type",
        "flow_regime",
        "status",
    ),
    "uncertainty": ("sample_id", "crossing", "alternative", "scenario", "aep_percent", "status", "failure"),
}


def _records(value: object) -> list[dict[str, object]]:
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in cast("list[object]", value)):
        msg = "Saved results must contain an array of objects."
        raise ValueError(msg)
    return cast("list[dict[str, object]]", value)


def _result_records(workflow: str, payload: object) -> tuple[list[dict[str, object]], dict[str, object]]:
    if workflow in {"scenario", "rating"}:
        return _records(payload), {}
    if not isinstance(payload, dict):
        msg = "Saved design or uncertainty results must be an object."
        raise ValueError(msg)
    container = cast("dict[str, object]", payload)
    key = "assessments" if workflow == "design" else "evaluations"
    return _records(container.get(key)), {name: value for name, value in container.items() if name != key}


def _summary_value(value: object) -> object:
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)
    return value


def export_scenario_audit_workbook(source: Path, target: Path) -> Path:
    """Export scenario evidence, including legacy saved results without manifests."""
    return export_culvert_audit_workbook(source, target, workflow="scenario")


def export_culvert_audit_workbook(source: Path, target: Path, *, workflow: str) -> Path:
    """Export saved results and effective inputs without rerunning hydraulics.

    The workbook is a view of exact saved JSON and the verified run manifest.
    Existing workbooks are protected by the shared exporter. Only legacy scenario
    JSON is accepted without a manifest; its unverified status is made explicit.
    """
    if target.suffix.lower() != ".xlsx":
        msg = "Audit workbook must have an .xlsx extension."
        raise ValueError(msg)
    if source.name != workflow_outputs(workflow)[0] and (
        workflow != "scenario" or source.with_name("scenario_manifest.json").exists()
    ):
        msg = f"Expected saved {workflow} JSON: {workflow_outputs(workflow)[0]}"
        raise ValueError(msg)
    payload = source.read_bytes()
    verification = read_verified_manifest(
        source.parent, workflow, source_bytes=payload, allow_legacy=workflow == "scenario"
    )
    decoded: object = json.loads(payload)
    records, context = _result_records(workflow, decoded)
    if verification is not None:
        manifest = verification[0]
        context = {"effective_project": manifest["effective_project"], "execution": manifest["execution"], **context}
    sheets = _audit_tables(workflow, records, context)
    sheets["Run Metadata"] = _frame(_metadata_rows(source, payload, verification), ("field", "value"))
    ExcelExporter().export_dataframes(
        {"culvert_audit": {"dataframes": list(sheets.values()), "sheets": list(sheets)}},
        output_directory=target.parent,
        file_name=target.name,
        include_data_dictionary=True,
        data_dictionary_metadata={
            "Workflow": f"Culvert {workflow} audit",
            "result_id": "One-based row number in the saved result array; zero denotes run-level inputs.",
            "field": "Path through the saved JSON or manifest, including zero-based array indices.",
            "reference_id": "Workbook-local identifier for a unique complete reference record.",
        },
    )
    return target


def _audit_tables(
    workflow: str, records: list[dict[str, object]], context: dict[str, object]
) -> dict[str, pd.DataFrame]:
    summary_columns = _SUMMARY_COLUMNS[workflow]
    summary: list[dict[str, object]] = []
    trace: list[dict[str, object]] = []
    parameters: list[dict[str, object]] = []
    inputs: list[dict[str, object]] = []
    notices: list[dict[str, object]] = []
    references: list[dict[str, object]] = []
    links: list[dict[str, object]] = []
    identifiers: dict[str, int] = {}
    for result_id, record in enumerate(records, 1):
        summary.append({"result_id": result_id, **{key: _summary_value(record.get(key)) for key in summary_columns}})
        for field, value in _walk(record):
            row = {"result_id": result_id, "field": field, "value": value}
            trace.append(row)
            if _is_input_field(field):
                inputs.append(row)
            if any(
                part in field
                for part in (
                    "adopted_roughness_",
                    "roughness_selection_basis",
                    "roughness_source",
                    "tailwater_resolution",
                    "coefficient_selection",
                    "loss_selection",
                )
            ):
                parameters.append(row)
            if _is_notice_field(field):
                notices.append(row)
        _add_reference_links(record, result_id, identifiers, references, links)
    _add_reference_links(context, 0, identifiers, references, links)
    run_inputs = [{"field": field, "value": value} for field, value in _walk(context)]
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
        "Run Inputs": _frame(run_inputs, ("field", "value")),
    }
    if workflow == "uncertainty":
        sheets.update(_uncertainty_summary_tables(context.get("summaries")))
    return sheets


def _is_input_field(field: str) -> bool:
    return (
        "crossing_definition." in field
        or field.startswith(("parameters[", "base_tailwater."))
        or field.endswith(
            (
                "scenario_source",
                "scenario_notes",
                "crossing_source",
                "crossing_notes",
                "alternative_source",
                "alternative_notes",
                "aep_percent",
                "base_discharge_m3s",
            )
        )
    )


def _is_notice_field(field: str) -> bool:
    return any(
        part in field
        for part in (
            "warnings[",
            "warning_codes[",
            "applicability_notices[",
            "applicability_codes[",
            "roughness_notices[",
            "failure_reasons[",
            "failures[",
            "failure.",
        )
    )


def _add_reference_links(
    record: object,
    result_id: int,
    identifiers: dict[str, int],
    references: list[dict[str, object]],
    links: list[dict[str, object]],
) -> None:
    for field, reference in _references(record):
        canonical = json.dumps(reference, sort_keys=True)
        if canonical not in identifiers:
            identifiers[canonical] = len(identifiers) + 1
            references.append({"reference_id": identifiers[canonical], **reference})
        links.append({"result_id": result_id, "field": field, "reference_id": identifiers[canonical]})


def _uncertainty_summary_tables(value: object) -> dict[str, pd.DataFrame]:
    summaries = _records(value)
    summary_columns = (
        "crossing",
        "scenario",
        "alternative",
        "evaluation_count",
        "eligible_count",
        "excluded_count",
        "status_counts",
        "warning_codes",
        "applicability_codes",
    )
    metrics_columns = ("metric", "unit", "count", "minimum", "maximum", "mean", "percentiles", "maximum_sample_id")
    summary_rows: list[dict[str, object]] = []
    metric_rows: list[dict[str, object]] = []
    for summary_id, summary in enumerate(summaries, 1):
        summary_rows.append(
            {"summary_id": summary_id, **{key: _summary_value(summary.get(key)) for key in summary_columns}}
        )
        for metric in _records(summary.get("metrics")):
            metric_rows.append(
                {"summary_id": summary_id, **{key: _summary_value(metric.get(key)) for key in metrics_columns}}
            )
    return {
        "Study Summaries": _frame(summary_rows, ("summary_id", *summary_columns)),
        "Study Metrics": _frame(metric_rows, ("summary_id", *metrics_columns)),
    }
