"""Shared protected multi-sheet exporter for reporting locations, not a results parser."""

from __future__ import annotations

__lazy_modules__: list[str] = ["pandas"]

import json
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import Literal

import pandas as pd
from loguru import logger

from ...classes.column_definitions import ColumnDefinition, ColumnMetadataRegistry
from ...classes.suffixes_and_dtypes import Config
from ...functions.excel_export import DATA_DICTIONARY_SHEET_NAME, ExcelExporter, ExportContent, build_data_dictionary
from ...functions.live_dashboard import LiveWorkflowDashboard, WorkflowMetric
from ...functions.versioning import get_tools_version
from ...processors.tuflow.processor_collection import ProcessorCollection


def _warn_missing_optional_companions(
    *,
    results: ProcessorCollection,
    products: tuple[tuple[str, str], ...],
    workflow_name: str,
) -> None:
    """Identify missing/filtered source families for each run without blocking partial reports."""
    requested_types = {data_type for data_type, _ in products}
    available_by_run: dict[str, set[str]] = {}
    for processor in results.processors:
        if processor.data_type in requested_types and not processor.df.empty:
            available_by_run.setdefault(processor.name_parser.raw_run_code, set()).add(processor.data_type)

    for run_code, available in sorted(available_by_run.items()):
        missing = sorted(requested_types - available)
        if missing:
            logger.warning(
                "{}: run '{}' has no usable optional companion(s) {} (available: {}); "
                "publishing available reporting products only. Missing input may be absent, invalid, or filtered.",
                workflow_name,
                run_code,
                ", ".join(f"*_{data_type}.csv" for data_type in missing),
                ", ".join(sorted(available)),
            )


def export_reporting_location_results(
    *,
    results: ProcessorCollection,
    products: tuple[tuple[str, str], ...],
    export_key: str,
    workflow_name: str,
    metric_label: str,
    measurement_notes: str,
    export_mode: Literal["excel", "parquet", "both"] = "excel",
    dashboard: LiveWorkflowDashboard | None = None,
) -> bool:
    """Preserve independent time histories and source summaries on distinct sheets."""
    if dashboard is not None:
        dashboard.set_phase("Aggregating")
    if not results.processors:
        logger.warning("No {} results to export.", workflow_name)
        return False

    frames: list[pd.DataFrame] = []
    sheets: list[str] = []
    sheet_definitions: dict[str, dict[str, ColumnDefinition]] = {}
    source_rows: list[dict[str, str]] = []
    default_registry = ColumnMetadataRegistry.default()
    processor_definitions = Config.get_instance().data_types
    for data_type, sheet_name in products:
        subset = results.get_processors_by_data_type(data_type)
        if not subset.processors:
            continue
        combined = subset.combine_raw()
        if combined.empty:
            continue
        frames.append(combined)
        sheets.append(sheet_name)
        definition = processor_definitions[data_type]
        sheet_definitions[sheet_name] = {
            column: replace(
                default_registry.definition_for(column, sheet_name), unit=definition.expected_column_units.get(column)
            )
            for column in map(str, combined.columns)
        }
        for processor in subset.processors:
            if processor.df.empty or "path" not in processor.df.columns:
                continue
            source_rows.append(
                {
                    "sheet": sheet_name,
                    "description": "Declarations recorded by the source processor",
                    "value_type": "source",
                    "source_path": str(processor.resolved_file_path),
                    "source_column_units": json.dumps(
                        processor.source_column_units, ensure_ascii=False, sort_keys=True
                    ),
                }
            )

    if not frames:
        logger.warning("No {} rows to export.", workflow_name)
        return False

    _warn_missing_optional_companions(results=results, products=products, workflow_name=workflow_name)

    if dashboard is not None:
        dashboard.set_metrics([WorkflowMetric(metric_label, value=sum(len(frame) for frame in frames), unit="rows")])
        dashboard.set_phase("Exporting")

    dictionary = build_data_dictionary(
        sheet_frames=dict(zip(sheets, frames, strict=True)),
        registry=ColumnMetadataRegistry(sheet_specific=sheet_definitions),
        metadata_rows={
            "Generated at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "Generator": f"ryan-tools {get_tools_version()}",
            "Workflow": workflow_name,
            "Times": "Simulation hours",
            "Measurements": measurement_notes,
            "Expected units": "The unit column records processor schema expectations. Blank means unregistered.",
            "Source units": (
                "Join source_path to path in the indicated data sheet. Declarations are listed only for sources "
                "whose rows retain path. source_column_units is a JSON object keyed by processed column. "
                "An absent key means unknown. The report does not rescale values."
            ),
        },
    )
    dictionary = pd.concat([dictionary, pd.DataFrame(source_rows)], ignore_index=True)
    export: ExportContent = {
        "dataframes": [*frames, dictionary],
        "sheets": [*sheets, DATA_DICTIONARY_SHEET_NAME],
    }
    ExcelExporter().export_dataframes(
        export_dict={export_key: export},
        output_directory=Path.cwd(),
        export_mode=export_mode,
        parquet_compression="gzip",
        literal_text=True,
    )
    return True
