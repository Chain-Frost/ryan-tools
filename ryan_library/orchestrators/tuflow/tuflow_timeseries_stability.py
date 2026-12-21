# ryan_library/orchestrators/tuflow/tuflow_timeseries_stability.py
"""Timeseries stability checks for TUFLOW outputs.

Supports PO CSV files and 1D Q CSV timeseries files.
"""

from __future__ import annotations

__lazy_modules__: list[str] = ["pandas"]

import concurrent.futures as cf
from collections import Counter
from collections.abc import Sequence
from pathlib import Path
from typing import Literal

from loguru import logger
from pandas import DataFrame

from ryan_library.functions.dashboard_workflow import await_future_with_dashboard_refresh
from ryan_library.functions.excel_export import ExcelExporter
from ryan_library.functions.live_dashboard import LiveWorkflowDashboard, WorkflowColumn, WorkflowStatus
from ryan_library.functions.loguru_helpers import setup_logger, worker_initializer
from ryan_library.functions.tuflow.po_timeseries_checks import (
    MALFORMED_INPUT_STATUSES,
    StabilityCheckConfig,
    StabilityCheckResult,
    add_missing_po_locations,
    analyze_stability_csv,
    analyze_stability_q_csv,
    collect_timeseries_files,
    describe_invalid_input,
    flatten_stability_results,
    normalize_result_types,
)

DEFAULT_RESULT_TYPES: tuple[str, ...] = ("PO",)
ACCEPTED_RESULT_TYPES: tuple[str, ...] = ("PO", "Q")
RESULT_TYPE_GLOBS: dict[str, str] = {
    "PO": "**/*_PO.csv",
    "Q": "**/*_1d_Q.csv",
}


def _analyze_stability_worker(path_str: str, result_type: str, config: StabilityCheckConfig) -> list[dict[str, object]]:
    path = Path(path_str)
    try:
        if result_type == "Q":
            results: list[StabilityCheckResult] = analyze_stability_q_csv(path=path, config=config)
        else:
            results = analyze_stability_csv(path=path, config=config)
        return flatten_stability_results(results=results)
    except Exception:
        # A chunked map failure cannot be attributed using the parent iterator index.
        logger.exception("Failed to analyse {} CSV input {}", result_type, path)
        raise


_NO_DATA_STATUSES: frozenset[str] = frozenset({"NO_DATA"})


_QA_DASHBOARD_COLUMNS: tuple[WorkflowColumn, ...] = (
    WorkflowColumn(header="#", source="index", justify="right", no_wrap=True),
    WorkflowColumn(header="State", source="status", no_wrap=True),
    WorkflowColumn(header="Duration", source="duration", no_wrap=True),
    WorkflowColumn(header="CSV file", source="label", no_wrap=True, overflow="ellipsis"),
    WorkflowColumn(header="Detail", source="detail", no_wrap=True, overflow="ellipsis"),
)


def _file_detail(*, rows: list[dict[str, object]], file_path: Path, status: WorkflowStatus) -> str:
    """Format file-level dashboard detail and log the full path on failure."""
    if status == "FAIL":
        reason = describe_invalid_input(rows)
        if any(row.get("status") == "MISSING_LOCATION" for row in rows):
            logger.error("Incomplete PO coverage {}: {}", file_path, reason)
        else:
            logger.error("Malformed CSV input {}: {}", file_path, reason)
        return f"Invalid: {reason}"
    return f"{len(rows)} diagnostic/result row(s)"


def _file_outcome(rows: list[dict[str, object]]) -> WorkflowStatus:
    """Separate parser failures from successful QA findings and valid empty inputs."""
    if not rows:
        return "SKIP"
    if any(row.get("input_health") == "INVALID" for row in rows):
        return "FAIL"
    statuses = {str(row.get("status", "")) for row in rows}
    if statuses & MALFORMED_INPUT_STATUSES:
        return "FAIL"
    if statuses <= _NO_DATA_STATUSES:
        return "SKIP"
    return "OK"


def main_processing(
    *,
    paths_to_process: Sequence[Path],
    csv_glob: str = "**/*_PO.csv",
    result_types: Sequence[str] | None = None,
    datatype_include: Sequence[str] = ("Flow", "Q"),
    datatype_case_sensitive: bool = False,
    location_include: Sequence[str] = (),
    location_exclude: Sequence[str] = (),
    location_case_sensitive: bool = False,
    required_po_locations: Sequence[str] = (),
    flat_tol: float = 1e-6,
    diff_rel_tol: float = 0.01,
    diff_abs_tol: float = 1e-6,
    max_sign_changes: int = 2,
    min_points: int = 5,
    max_workers: int | None = None,
    chunksize: int = 1,
    console_log_level: str = "INFO",
    output_dir: Path | None = None,
    export_mode: Literal["excel", "parquet", "both"] = "excel",
    use_live_dashboard: bool = True,
    live_refresh_per_second: float = 2.0,
    live_max_rows: int = 10,
) -> bool:
    """Run stability checks for selected TUFLOW timeseries CSV files and export a summary.

    Args:
        paths_to_process: Directories to scan for timeseries CSVs.
        csv_glob: Deprecated PO glob argument retained for compatibility.
        result_types: Result file families to process: "PO", "Q", or "all".
        datatype_include: Measurement types to include (e.g., "Flow", "Q").
        datatype_case_sensitive: Whether datatype filtering is case-sensitive.
        location_include: Optional location allow-list.
        location_exclude: Optional location block-list.
        location_case_sensitive: Whether location filtering and required names are case-sensitive.
        required_po_locations: Names required in each PO file after all filters. Empty disables
            this check. One matching selected datatype is sufficient. Does not check sample quality.
        flat_tol: Range threshold for considering a series flat.
        diff_rel_tol: Relative tolerance (of range) for ignoring step noise.
        diff_abs_tol: Absolute tolerance for ignoring step noise.
        max_sign_changes: Maximum sign changes allowed before flagging unstable.
        min_points: Minimum points required for stability evaluation.
        max_workers: Process pool size for parallel analysis.
        chunksize: Task chunk size for the process pool.
        console_log_level: Loguru console log level.
        output_dir: Optional output directory for exports.
        export_mode: "excel", "parquet", or "both".
    """
    config = StabilityCheckConfig(
        datatype_include=datatype_include,
        datatype_case_sensitive=datatype_case_sensitive,
        location_include=location_include,
        location_exclude=location_exclude,
        location_case_sensitive=location_case_sensitive,
        flat_tol=flat_tol,
        diff_rel_tol=diff_rel_tol,
        diff_abs_tol=diff_abs_tol,
        max_sign_changes=max_sign_changes,
        min_points=min_points,
    )

    dashboard = LiveWorkflowDashboard(
        title="TUFLOW Timeseries Stability",
        subtitle="PO and 1D Q CSV timeseries",
        enabled=use_live_dashboard,
        refresh_per_second=live_refresh_per_second,
        max_rows=live_max_rows,
        columns=_QA_DASHBOARD_COLUMNS,
        clear_before_exit=True,
    )
    with setup_logger(
        console_log_level=console_log_level,
        console_in_parent=use_live_dashboard and dashboard.console.is_terminal,
    ) as log_queue:
        with dashboard, log_queue.drain_console_on_exit():
            try:
                dashboard.set_phase("Discovering")
                effective_result_types: tuple[str, ...] = normalize_result_types(
                    result_types=result_types,
                    accepted=ACCEPTED_RESULT_TYPES,
                    default=DEFAULT_RESULT_TYPES,
                    strict=True,
                )
                result_type_globs: dict[str, str] = {**RESULT_TYPE_GLOBS, "PO": csv_glob}
                files: list[tuple[Path, str]] = collect_timeseries_files(
                    paths_to_process=paths_to_process,
                    result_types=effective_result_types,
                    result_type_globs=result_type_globs,
                )
                dashboard.set_tasks(
                    labels=[f"{result_type}: {path.name}" for path, result_type in files],
                    files=[path for path, _ in files],
                )
                if not files or (required_po_locations and not any(kind == "PO" for _, kind in files)):
                    detail = (
                        f"No PO files selected for required locations: {', '.join(required_po_locations)}"
                        if required_po_locations
                        else "No matching timeseries CSV files."
                    )
                    logger.log("ERROR" if required_po_locations else "INFO", "{}", detail)
                    dashboard.finish(outcome="FAILED" if required_po_locations else "SKIPPED", detail=detail)
                    return not required_po_locations

                logger.info(
                    "Processing {} timeseries CSV file(s) for stability checks ({}).",
                    len(files),
                    ", ".join(effective_result_types),
                )
                dashboard.set_phase("Processing")
                all_rows: list[dict[str, object]] = []
                status_counts: Counter[WorkflowStatus] = Counter()
                # Preserve ordered/chunked pool results while a single helper
                # thread waits on each blocking iterator result. The coordinator
                # can then refresh the dashboard throughout slow-file processing.
                with (
                    cf.ProcessPoolExecutor(
                        max_workers=max_workers,
                        initializer=worker_initializer,
                        initargs=(log_queue,),
                    ) as executor,
                    cf.ThreadPoolExecutor(max_workers=1) as waiter,
                ):
                    rows_iter = iter(
                        executor.map(
                            _analyze_stability_worker,
                            (str(path) for path, _ in files),
                            (result_type for _, result_type in files),
                            (config for _ in files),
                            chunksize=chunksize,
                        )
                    )
                    for index in range(1, len(files) + 1):
                        dashboard.mark_running(index=index)
                        dashboard.refresh(force=True)
                        pending = waiter.submit(next, rows_iter)
                        rows = await_future_with_dashboard_refresh(
                            future=pending,
                            dashboard=dashboard,
                            refresh_per_second=live_refresh_per_second,
                        )
                        path, result_type = files[index - 1]
                        if result_type == "PO":
                            add_missing_po_locations(
                                rows, path=path, required=required_po_locations, case_sensitive=location_case_sensitive
                            )
                        status = _file_outcome(rows)
                        status_counts[status] += 1
                        detail = _file_detail(rows=rows, file_path=path, status=status)
                        dashboard.mark_finished(index=index, status=status, detail=detail)
                        if rows:
                            all_rows.extend(rows)

                dashboard.set_phase("Aggregating")
                if not all_rows:
                    logger.info("No matching data columns after filters. Skipping export.")
                    dashboard.finish(outcome="SKIPPED", detail="no matching series")
                    return True

                out_df = DataFrame(data=all_rows)
                first_cols: list[str] = [
                    "run_code",
                    "status",
                    "datatype",
                    "location",
                    "points",
                    "sign_changes",
                    "nonzero_steps",
                    "value_range",
                    "delta_tol",
                    "value_min",
                    "value_max",
                    "start_value",
                    "end_value",
                    "start_time",
                    "end_time",
                    "time_span",
                    "max_abs_step",
                    "mean_abs_step",
                    "raw_run_code",
                    "trim_run_code",
                    "data_type",
                    "TP",
                    "TP_num",
                    "Duration",
                    "Duration_m",
                    "AEP",
                    "AEP_value",
                    "file",
                ]
                ordered: list[str] = [c for c in first_cols if c in out_df.columns] + [
                    c for c in out_df.columns if c not in first_cols
                ]
                out_df: DataFrame = out_df.reindex(columns=ordered)

                dashboard.set_phase("Exporting")
                ExcelExporter().save_to_excel(
                    data_frame=out_df,
                    file_name_prefix="timeseries_stability",
                    sheet_name="Summary",
                    output_directory=output_dir,
                    export_mode=export_mode,
                    parquet_compression="gzip",
                    include_data_dictionary=True,
                    data_dictionary_metadata={"Workflow": "Timeseries stability"},
                )
                logger.info("Timeseries stability export complete.")

                if status_counts["FAIL"]:
                    logger.error(
                        "{} input file(s) failed validation; diagnostic rows were retained in the report.",
                        status_counts["FAIL"],
                    )
                    dashboard.finish(
                        outcome="FAILED", detail=f"{status_counts['FAIL']} failed file(s); partial report exported"
                    )
                    return False
                if not status_counts["OK"]:
                    dashboard.finish(outcome="SKIPPED", detail="diagnostic-only report exported")
                    return True

                dashboard.finish(outcome="SUCCESS", detail=f"{len(all_rows)} checked row(s) exported")
                return True
            except KeyboardInterrupt:
                dashboard.finish(outcome="INTERRUPTED", detail="processing interrupted")
                raise
            except Exception:
                logger.exception("Timeseries stability workflow failed.")
                dashboard.finish(outcome="FAILED", detail="processing or export failed")
                raise
