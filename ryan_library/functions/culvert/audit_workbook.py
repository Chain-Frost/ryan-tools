"""Export saved culvert scenario records as a readable engineering audit workbook."""

import hashlib
import json
from collections.abc import Iterator, Sequence
from math import isclose
from pathlib import Path
from typing import cast

import pandas as pd
from openpyxl import load_workbook

from ..excel_export import DATA_DICTIONARY_SHEET_NAME, ExcelExporter, WorkbookOptions
from .run_manifest import WORKFLOW_OUTPUTS, verified_run_manifest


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


def _references(value: object, path: str = "") -> Iterator[tuple[str, dict[str, object]]]:
    if isinstance(value, dict):
        record = cast("dict[str, object]", value)
        if {
            "source_id",
            "publication",
            "edition",
            "locator",
            "applicability",
        } <= record.keys():
            yield path, record
        else:
            for key, child in record.items():
                yield from _references(child, f"{path}.{key}" if path else key)
    elif isinstance(value, list):
        for index, child in enumerate(cast("list[object]", value)):
            yield from _references(child, f"{path}[{index}]")


def _frame(rows: list[dict[str, object]], columns: Sequence[str]) -> pd.DataFrame:
    return pd.DataFrame(
        [{key: row.get(key) for key in columns} for row in rows],
        columns=pd.Index(columns),
        dtype=object,
    )


def _same_cell(actual: object, expected: object) -> bool:
    """Compare saved scalar values without confusing booleans, text and numbers."""
    if isinstance(expected, bool):
        return isinstance(actual, bool) and actual == expected
    if isinstance(expected, float):
        return (
            isinstance(actual, (int, float))
            and not isinstance(actual, bool)
            and isclose(actual, expected, rel_tol=1e-15, abs_tol=0.0)
        )
    if isinstance(expected, int):
        return isinstance(actual, (int, float)) and not isinstance(actual, bool) and actual == expected
    if expected == "":
        return actual is None  # Excel cannot distinguish a blank cell from an empty string.
    return actual == expected


def _verify_workbook(path: Path, sheets: dict[str, pd.DataFrame]) -> None:
    """Reject changed cells, unexpected rows and nonliteral text before publication."""
    book = load_workbook(path, read_only=True, data_only=False)
    try:
        if set(book.sheetnames) != {*sheets, DATA_DICTIONARY_SHEET_NAME}:
            msg = "Audit workbook sheet names differ from the source tables."
            raise ValueError(msg)
        for name, frame in sheets.items():
            records = (tuple(frame.columns), *frame.itertuples(index=False, name=None))
            for row, expected in zip(book[name].iter_rows(), records, strict=True):
                for cell, value in zip(row, expected, strict=True):
                    if cell.data_type in {"f", "e"} or not _same_cell(cell.value, value):
                        msg = f"Saved audit cell differs from the source record in {name}."
                        raise ValueError(msg)
    finally:
        book.close()


def _metadata_rows(source: Path, payload: bytes, workflow: str = "scenario") -> list[dict[str, object]]:
    digest = hashlib.sha256(payload).hexdigest()
    rows: list[dict[str, object]] = [
        {"field": "saved_results_file", "value": str(source)},
        {"field": "saved_results_sha256", "value": digest},
    ]
    verified = verified_run_manifest(source, payload, workflow, allow_legacy=workflow == "scenario")
    if verified is None:
        return rows
    manifest, fingerprint = verified
    rows.append({"field": "run_manifest_sha256", "value": fingerprint})
    rows.append(
        {
            "field": "effective_project_sha256",
            "value": manifest["effective_project_sha256"],
        }
    )
    config = cast("dict[str, object]", manifest["effective_project"])
    for key in ("name", "source", "notes"):
        if config.get(key):
            rows.append({"field": f"project_{key}", "value": config[key]})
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
        summary.append(
            {
                "result_id": result_id,
                **{key: record.get(key) for key in summary_columns},
            }
        )
        for field, value in _walk(record):
            row = {"result_id": result_id, "field": field, "value": value}
            trace.append(row)
            if field.startswith("crossing_definition.") or field in {
                "discharge_m3s",
                "target_headwater_elevation_m",
                "tailwater_was_event_override",
                "tailwater_override_elevation_m",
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
                    "roughness_source.",
                    "coefficient_selection",
                    "loss_selection",
                )
            ):
                parameters.append(row)
            if any(
                part in field
                for part in (
                    "warnings[",
                    "applicability_notices[",
                    "roughness_notices[",
                )
            ):
                notices.append(row)
        for field, reference in _references(record):
            canonical = json.dumps(reference, sort_keys=True)
            if canonical not in identifiers:
                identifiers[canonical] = len(identifiers) + 1
                references.append({"reference_id": identifiers[canonical], **reference})
            links.append(
                {
                    "result_id": result_id,
                    "field": field,
                    "reference_id": identifiers[canonical],
                }
            )
    sheets = {
        "Summary": _frame(summary, ("result_id", *summary_columns)),
        "Inputs": _frame(inputs, ("result_id", "field", "value")),
        "Adopted Parameters": _frame(parameters, ("result_id", "field", "value")),
        "Warnings and Applicability": _frame(notices, ("result_id", "field", "value")),
        "Calculation Trace": _frame(trace, ("result_id", "field", "value")),
        "Reference Links": _frame(links, ("result_id", "field", "reference_id")),
        "References": _frame(
            references,
            (
                "reference_id",
                "source_id",
                "publication",
                "edition",
                "locator",
                "url",
                "applicability",
                "notes",
            ),
        ),
        "Run Metadata": _frame(_metadata_rows(source, payload), ("field", "value")),
    }
    return _write_audit_workbook(target, sheets, "scenario")


def _write_audit_workbook(target: Path, sheets: dict[str, pd.DataFrame], workflow: str) -> Path:
    ExcelExporter().export_dataframes(
        {
            "culvert_audit": {
                "dataframes": list(sheets.values()),
                "sheets": list(sheets),
            }
        },
        output_directory=target.parent,
        file_name=target.name,
        include_data_dictionary=True,
        workbook_options=WorkbookOptions(verify=lambda staged: _verify_workbook(staged, sheets)),
        data_dictionary_metadata={
            "Workflow": f"Culvert {workflow} audit",
            "result_id": "One-based row number in the corresponding saved result array.",
            "field": "Path through the saved JSON, including zero-based array indices.",
            "reference_id": "Workbook-local identifier for a unique complete reference record.",
        },
    )
    return target


def _record(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        msg = "Saved audit record must be an object."
        raise ValueError(msg)
    return cast("dict[str, object]", value)


def _record_list(value: object) -> list[dict[str, object]]:
    if not isinstance(value, list):
        msg = "Saved audit records must be an array."
        raise ValueError(msg)
    return [_record(item) for item in cast("list[object]", value)]


def _summary_frame(records: Sequence[dict[str, object]], columns: Sequence[str]) -> pd.DataFrame:
    return _frame([{"result_id": i, **record} for i, record in enumerate(records, 1)], ("result_id", *columns))


def _design_tables(payload: object) -> dict[str, pd.DataFrame]:
    root = _record(payload)
    assessments = _record_list(root.get("assessments"))
    failures: list[dict[str, object]] = []
    scenarios: list[dict[str, object]] = []
    for result_id, assessment in enumerate(assessments, 1):
        failures.extend({"result_id": result_id, **failure} for failure in _record_list(assessment.get("failures")))
        scenarios.extend(
            {"candidate_id": result_id, **result} for result in _record_list(assessment.get("scenario_results"))
        )
    return {
        "Summary": _summary_frame(assessments, ("candidate", "passed", "worst_status")),
        "Design criteria": _frame(
            [{"field": field, "value": value} for field, value in _walk(root.get("design_criteria"))],
            ("field", "value"),
        ),
        "Candidate selection": _frame(
            [{"recommended_candidate": root.get("recommended_candidate")}], ("recommended_candidate",)
        ),
        "Candidate failures": _frame(failures, ("result_id", "code", "scenario", "message")),
        "Candidate scenarios": _summary_frame(
            scenarios,
            (
                "candidate_id",
                "scenario",
                "aep_percent",
                "discharge_m3s",
                "headwater_elevation_m",
                "maximum_outlet_velocity_ms",
                "status",
            ),
        ),
    }


def _rating_tables(payload: object) -> dict[str, pd.DataFrame]:
    return {
        "Summary": _summary_frame(
            _record_list(payload),
            (
                "crossing",
                "discharge_m3s",
                "headwater_elevation_m",
                "headwater_depth_m",
                "tailwater_elevation_m",
                "tailwater_depth_m",
                "outlet_velocity_ms",
                "control_type",
                "flow_regime",
                "status",
            ),
        )
    }


def _uncertainty_tables(payload: object) -> dict[str, pd.DataFrame]:
    root = _record(payload)
    evaluations = _record_list(root.get("evaluations"))
    summaries = _record_list(root.get("summaries"))
    policy = _record(root.get("aggregation_policy"))
    accepted = policy.get("accepted_statuses")
    if not isinstance(accepted, list) or not all(isinstance(status, str) for status in cast("list[object]", accepted)):
        msg = "Invalid saved uncertainty aggregation policy."
        raise ValueError(msg)
    accepted_statuses = cast("list[str]", accepted)
    metrics: list[dict[str, object]] = []
    for result_id, summary in enumerate(summaries, 1):
        metrics.extend({"result_id": result_id, **metric} for metric in _record_list(summary.get("metrics")))
    return {
        "Summary": _summary_frame(
            summaries,
            ("crossing", "scenario", "alternative", "evaluation_count", "eligible_count", "excluded_count"),
        ),
        "Evaluations": _summary_frame(
            [
                {
                    **evaluation,
                    "eligible_status": evaluation.get("status") in accepted_statuses,
                    "failure_message": (
                        _record(evaluation["failure"]).get("message") if evaluation.get("failure") is not None else None
                    ),
                }
                for evaluation in evaluations
            ],
            (
                "sample_id",
                "crossing",
                "scenario",
                "alternative",
                "aep_percent",
                "status",
                "eligible_status",
                "base_discharge_m3s",
                "failure_message",
            ),
        ),
        "Metrics": _frame(
            metrics, ("result_id", "metric", "unit", "count", "minimum", "maximum", "mean", "maximum_sample_id")
        ),
        "Sampling and aggregation": _frame(
            [
                {"field": field, "value": value}
                for key in ("study", "sampling_policy", "aggregation_policy")
                for field, value in _walk(root.get(key), key)
            ],
            ("field", "value"),
        ),
    }


def _detail_tables(payload: object, manifest: dict[str, object]) -> dict[str, pd.DataFrame]:
    """Retain saved scalars and deduplicate references without reevaluating hydraulics."""
    trace = [{"field": field, "value": value} for field, value in _walk(payload)]
    adopted = [
        row
        for row in trace
        if any(
            part in str(row["field"])
            for part in (
                "adopted_roughness_",
                "roughness_selection_basis",
                "coefficient_selection",
                "loss_selection",
                "roughness_source.",
                "tailwater_resolution.",
            )
        )
    ]
    warnings = [
        row
        for row in trace
        if any(
            part in str(row["field"])
            for part in (
                "warnings[",
                "applicability_notices[",
                "roughness_notices[",
                "failure_reasons[",
                "failures[",
                ".failure.",
            )
        )
    ]
    refs: list[dict[str, object]] = []
    links: list[dict[str, object]] = []
    identifiers: dict[str, int] = {}
    for field, reference in _references({"results": payload, "effective_project": manifest["effective_project"]}):
        key = json.dumps(reference, sort_keys=True)
        if key not in identifiers:
            identifiers[key] = len(identifiers) + 1
            refs.append({"reference_id": identifiers[key], **reference})
        links.append({"field": field, "reference_id": identifiers[key]})
    fields = ("field", "value")
    return {
        "Effective inputs": _frame(
            [
                {"field": field, "value": value}
                for key in ("effective_project", "execution")
                for field, value in _walk(manifest.get(key), key)
            ],
            fields,
        ),
        "Adopted Parameters": _frame(adopted, fields),
        "Warnings and Applicability": _frame(warnings, fields),
        "Calculation Trace": _frame(trace, fields),
        "Reference Links": _frame(links, ("field", "reference_id")),
        "References": _frame(
            refs, ("reference_id", "source_id", "publication", "edition", "locator", "url", "applicability", "notes")
        ),
    }


def export_run_audit_workbook(source: Path, target: Path, workflow: str) -> Path:
    """Report one complete sealed design, rating or uncertainty run without rerunning hydraulics."""
    if workflow == "scenario":
        return export_scenario_audit_workbook(source, target)
    if workflow not in WORKFLOW_OUTPUTS or target.suffix.lower() != ".xlsx":
        msg = "Unsupported audit workflow or workbook extension."
        raise ValueError(msg)
    raw = source.read_bytes()
    verified = verified_run_manifest(source, raw, workflow)
    if verified is None:
        msg = "A complete run manifest is required."
        raise ValueError(msg)
    manifest, _ = verified
    payload: object = json.loads(raw)
    if workflow == "design":
        sheets = _design_tables(payload)
    elif workflow == "rating":
        sheets = _rating_tables(payload)
    else:
        sheets = _uncertainty_tables(payload)
    sheets.update(_detail_tables(payload, manifest))
    sheets["Run Metadata"] = _frame(_metadata_rows(source, raw, workflow), ("field", "value"))
    return _write_audit_workbook(target, sheets, workflow)
