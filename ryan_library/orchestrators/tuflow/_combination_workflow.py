# ryan_library/orchestrators/tuflow/_combination_workflow.py
"""Internal helper for orchestrating TUFLOW combination workflows (PO, POMM, etc.).

This module extracts the shared workflow of parsing directories, executing processors in parallel,
and exporting combined datasets to keep the public orchestrator entry points focused.
"""

from typing import TypeVar

__lazy_modules__: list[str] = ["pandas"]

from collections.abc import Callable, Collection, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, Protocol

import pandas as pd
from loguru import logger

from ryan_library.classes.suffixes_and_dtypes import SuffixesConfig
from ryan_library.functions.excel_export import ExcelExporter, ExportContent
from ryan_library.functions.file_utils import ensure_output_directory
from ryan_library.functions.live_dashboard import LiveWorkflowDashboard, WorkflowMetric
from ryan_library.functions.loguru_helpers import LoguruMultiprocessingLogger, setup_logger
from ryan_library.functions.tuflow.tuflow_common import (
    TUFLOW_CSV_DASHBOARD_COLUMNS,
    CombinationRun,
    FileBatchProgress,
    collect_files,
    log_failed_inputs,
    process_files_in_parallel,
)
from ryan_library.functions.tuflow.wrapper_helpers import (
    normalize_data_types,
    validate_discovery_settings,
    warn_on_invalid_types,
)
from ryan_library.processors.tuflow.base_processor import BaseProcessor
from ryan_library.processors.tuflow.processor_collection import ProcessorCollection

_COMBINE_AND_EXPORT_RESULTS_T = TypeVar("_COMBINE_AND_EXPORT_RESULTS_T", bound="CombinationResults")


class CombinationResults(Protocol):
    """Minimum result-collection interface required by the shared exporter."""

    @property
    def processors(self) -> Sequence[object]: ...


class CombinationExporter(Protocol):
    """Public combination exporter, with optional display lifecycle support."""

    def __call__(
        self,
        *,
        results: ProcessorCollection,
        export_mode: Literal["excel", "parquet", "both"] = "excel",
        dashboard: LiveWorkflowDashboard | None = None,
        run_details: CombinationRun | None = None,
    ) -> bool | None: ...


def execute_combination_workflow(
    *,
    paths_to_process: list[Path],
    include_data_types: list[str] | None,
    default_data_types: tuple[str, ...],
    accepted_data_types: frozenset[str],
    context_name: str,
    export_results: CombinationExporter,
    console_log_level: str | None = None,
    locations_to_include: Collection[str] | None = None,
    export_mode: Literal["excel", "parquet", "both"] = "excel",
    use_live_dashboard: bool = True,
    live_refresh_per_second: float = 2.0,
    live_max_rows: int = 10,
    log_file: str | None = None,
    file_log_level: str = "INFO",
    run_details: CombinationRun | None = None,
) -> bool:
    """Discover, process, combine and export with a truthful full-workflow status."""
    requested_types, invalid_types = normalize_data_types(
        requested=include_data_types,
        default=default_data_types,
        accepted=accepted_data_types,
    )
    validate_discovery_settings(
        paths_to_process=paths_to_process,
        selected_data_types=requested_types,
        accepted_data_types=accepted_data_types,
        context=context_name,
    )
    normalized_locations: frozenset[str] = BaseProcessor.normalize_locations(locations=locations_to_include)
    dashboard = LiveWorkflowDashboard(
        title=context_name,
        enabled=use_live_dashboard,
        refresh_per_second=live_refresh_per_second,
        max_rows=live_max_rows,
        columns=TUFLOW_CSV_DASHBOARD_COLUMNS,
    )
    progress = run_details.progress if run_details is not None else FileBatchProgress()
    console_level = (
        console_log_level if console_log_level is not None else ("SUCCESS" if use_live_dashboard else "INFO")
    )
    with setup_logger(
        console_log_level=console_level,
        log_file=log_file,
        file_log_level=file_log_level,
        console_in_parent=run_details is not None,
    ) as log_queue:
        with dashboard:
            try:
                dashboard.set_phase("Discovering")
                warn_on_invalid_types(
                    invalid_types=invalid_types,
                    accepted_types=accepted_data_types,
                    context=context_name,
                )
                csv_file_list: list[Path] = collect_files(
                    paths_to_process=paths_to_process,
                    include_data_types=requested_types,
                    suffixes_config=SuffixesConfig.get_instance(),
                )
                if run_details is not None:
                    run_details.discovered = len(csv_file_list)
                if not csv_file_list:
                    warn_on_invalid_types(
                        invalid_types=invalid_types,
                        accepted_types=accepted_data_types,
                        context=f"{context_name} completed",
                    )
                    logger.info("No valid files found to process.")
                    dashboard.finish(outcome="SKIPPED", detail="no inputs")
                    return True

                dashboard.set_phase("Processing")
                results_set: ProcessorCollection = process_files_in_parallel(
                    file_list=csv_file_list,
                    log_queue=log_queue,
                    log_level=console_level,
                    entity_filters=normalized_locations or None,
                    dashboard=dashboard if use_live_dashboard else None,
                    batch_progress=progress,
                )
                if (
                    progress.failed
                    or progress.scheduled != len(csv_file_list)
                    or progress.completed != progress.scheduled
                ):
                    log_failed_inputs(progress=progress, context=context_name)
                    msg = (
                        f"{context_name}: {progress.failed}/{len(csv_file_list)} input(s) failed; "
                        f"{progress.completed} completed; report not exported"
                    )
                    raise RuntimeError(msg)
                dashboard.set_phase("Aggregating")
                # Keep the established public exporter entry point, including
                # calls made by clients without a dashboard.
                if run_details is not None:
                    exported = export_results(
                        results=results_set,
                        export_mode=export_mode,
                        dashboard=dashboard if use_live_dashboard else None,
                        run_details=run_details,
                    )
                elif use_live_dashboard:
                    exported = export_results(results=results_set, export_mode=export_mode, dashboard=dashboard)
                else:
                    exported = export_results(results=results_set, export_mode=export_mode)
                logger.info("End of {} processing", context_name)
                warn_on_invalid_types(
                    invalid_types=invalid_types,
                    accepted_types=accepted_data_types,
                    context=f"{context_name} completed",
                )
                dashboard.set_phase("Complete")
                outcome = "SKIPPED" if exported is False else "SUCCESS"
                dashboard.finish(outcome=outcome, detail="report exported" if exported is not False else "no output")
                return True
            except KeyboardInterrupt:
                dashboard.finish(outcome="INTERRUPTED", detail="processing interrupted")
                raise
            except Exception:
                logger.exception("{} workflow failed during processing or export.", context_name)
                dashboard.finish(outcome="FAILED", detail="processing or export failed")
                raise


def combine_and_export_results(
    *,
    results: _COMBINE_AND_EXPORT_RESULTS_T,
    export_mode: Literal["excel", "parquet", "both"],
    export_prefix: str,
    export_sheet_name: str,
    export_metadata: dict[str, str],
    combine_callable: Callable[[_COMBINE_AND_EXPORT_RESULTS_T], pd.DataFrame],
    dashboard: LiveWorkflowDashboard | None = None,
    row_metric_label: str | None = None,
    run_details: CombinationRun | None = None,
    output_dir: Path | None = None,
) -> bool:
    """Export the existing DataFrame and return whether an output was produced."""
    if dashboard is not None:
        dashboard.set_phase("Aggregating")
    if not results.processors:
        logger.warning("No results to export.")
        return False

    combined_df: pd.DataFrame = combine_callable(results)
    if dashboard is not None and row_metric_label is not None:
        dashboard.set_metrics([WorkflowMetric(row_metric_label, value=len(combined_df), unit="rows")])
    if combined_df.empty:
        logger.warning("No combined data found. Skipping export.")
        return False

    if dashboard is not None:
        dashboard.set_phase("Exporting")
    destination = output_dir or Path.cwd()
    ensure_output_directory(output_dir=destination)
    exporter: ExcelExporter = ExcelExporter()
    try:
        exporter.save_to_excel(
            data_frame=combined_df,
            file_name_prefix=export_prefix,
            sheet_name=export_sheet_name,
            output_directory=destination,
            export_mode=export_mode,
            parquet_compression="gzip",
            include_data_dictionary=True,
            data_dictionary_metadata=export_metadata,
        )
    finally:
        if run_details is not None:
            run_details.outputs = exporter.published_paths
    return True


@dataclass(frozen=True)
class CulvertCombination:
    """Report layout and aggregation that distinguish the two culvert workflows."""

    title: str
    data_types: tuple[str, ...]
    prefix: str
    sheets: tuple[str, ...]
    metric: str
    aggregate: Callable[[ProcessorCollection], list[pd.DataFrame]]


def execute_culvert_combination(
    *,
    spec: CulvertCombination,
    paths_to_process: list[Path],
    include_data_types: Collection[str] | None,
    locations_to_include: Collection[str] | None,
    console_log_level: str | None,
    output_dir: Path | None,
    export_mode: Literal["excel", "parquet", "both"],
    use_live_dashboard: bool,
    live_refresh_per_second: float,
    live_max_rows: int,
    log_file: str | None,
    file_log_level: str,
    run_details: CombinationRun | None,
    setup_logging: Callable[..., LoguruMultiprocessingLogger],
    read_collection: Callable[..., ProcessorCollection],
    create_exporter: Callable[[], ExcelExporter],
) -> bool:
    """Run the established culvert batch lifecycle and report any failed inputs."""
    accepted = frozenset(spec.data_types)
    requested_types, _ = normalize_data_types(include_data_types, spec.data_types, accepted)
    validate_discovery_settings(
        paths_to_process=paths_to_process,
        selected_data_types=requested_types,
        accepted_data_types=accepted,
        context=spec.title,
    )
    locations = BaseProcessor.normalize_locations(locations=locations_to_include)
    dashboard = LiveWorkflowDashboard(
        title=spec.title,
        enabled=use_live_dashboard,
        refresh_per_second=live_refresh_per_second,
        max_rows=live_max_rows,
    )
    progress = run_details.progress if run_details is not None else FileBatchProgress()
    console_level = (
        console_log_level if console_log_level is not None else ("SUCCESS" if use_live_dashboard else "INFO")
    )
    with (
        setup_logging(
            console_log_level=console_level,
            log_file=log_file,
            file_log_level=file_log_level,
            console_in_parent=run_details is not None,
        ) as log_queue,
        dashboard,
    ):
        try:
            dashboard.set_phase("Discovering")
            collection = read_collection(
                paths_to_process=paths_to_process,
                include_data_types=requested_types,
                log_queue=log_queue,
                console_log_level=console_level,
                dashboard=dashboard if use_live_dashboard else None,
                batch_progress=progress,
            )
            if locations:
                collection.filter_locations(locations=locations)
            if not collection.processors:
                logger.warning("No result files were processed. Skipping export.")
                dashboard.finish(outcome="FAILED" if progress.failed else "SKIPPED", detail="no results to export")
                return progress.failed == 0

            dashboard.set_phase("Aggregating")
            frames = spec.aggregate(collection)
            dashboard.set_metrics(
                [
                    WorkflowMetric("Files finished", progress.completed, unit="files", total=progress.scheduled),
                    WorkflowMetric(spec.metric, len(frames[0]), unit="rows"),
                ]
            )
            if all(frame.empty for frame in frames):
                logger.warning("Combined culvert results are empty. Skipping export.")
                dashboard.finish(outcome="FAILED" if progress.failed else "SKIPPED", detail="no combined data")
                return progress.failed == 0

            dashboard.set_phase("Exporting")
            export_dict: dict[str, ExportContent] = {
                spec.prefix: {"dataframes": frames, "sheets": list(spec.sheets)},
            }
            exporter = create_exporter()
            try:
                exporter.export_dataframes(
                    export_dict=export_dict,
                    output_directory=output_dir,
                    export_mode=export_mode,
                    parquet_compression="gzip",
                    include_data_dictionary=True,
                    data_dictionary_metadata={"Workflow": spec.title},
                )
            finally:
                if run_details is not None:
                    run_details.outputs = exporter.published_paths

            logger.info("{} export complete.", spec.title)
            dashboard.set_phase("Complete")
            dashboard.finish(
                outcome="FAILED" if progress.failed else "SUCCESS",
                detail="exported with input failures" if progress.failed else "report exported",
            )
            return progress.failed == 0
        except KeyboardInterrupt:
            dashboard.finish(outcome="INTERRUPTED", detail="processing interrupted")
            raise
        except Exception:
            logger.exception("{} workflow failed.", spec.title)
            dashboard.finish(outcome="FAILED", detail="processing or export failed")
            raise
