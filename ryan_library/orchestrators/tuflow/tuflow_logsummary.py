# ryan_library/orchestrators/tuflow/tuflow_logsummary.py
"""TUFLOW Log Summary.

This module parses TUFLOW log files (*.tlf) in parallel to extract simulation metadata and key performance metrics
(timestamps, errors, warnings, durations).
It aggregates this information into a summary Excel report.
"""

__lazy_modules__ = ["pandas"]

from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Literal

import pandas as pd
from loguru import logger

from ryan_library.functions.dashboard_workflow import run_dashboard_workflow
from ryan_library.functions.dataframe_helpers import (
    merge_and_sort_data,
    reorder_columns,
)
from ryan_library.functions.excel_export import ExcelExporter
from ryan_library.functions.file_utils import find_files_parallel
from ryan_library.functions.live_dashboard import LiveWorkflowDashboard, WorkflowColumn, WorkflowMetric, WorkflowStatus
from ryan_library.functions.loguru_helpers import LogQueue, setup_logger
from ryan_library.functions.multiprocessing_helpers import calculate_pool_size
from ryan_library.functions.parse_tlf import (
    finalise_data,
    get_log_lines,
    is_complete_tlf,
    process_top_lines,
    search_for_completion,
)
from ryan_library.functions.path_stuff import convert_to_relative_path
from ryan_library.functions.tuflow.hpc_companion import read_hpc_companion_metrics

LogSummaryStatus = Literal["OK", "SKIP", "FAIL"]

LOG_SUMMARY_DASHBOARD_COLUMNS: tuple[WorkflowColumn, ...] = (
    WorkflowColumn(header="State", source="status", no_wrap=True),
    WorkflowColumn(header="Size", source="metadata", metadata_key="size", justify="right", no_wrap=True),
    WorkflowColumn(header="Duration", source="duration", no_wrap=True),
    WorkflowColumn(header="Log file", source="label", no_wrap=True, overflow="ellipsis"),
)

LOG_SUMMARY_PRIORITIZED_COLUMNS: tuple[str, ...] = (
    "Runcode",
    "clean_run_code",
    "trim_run_code",
    "trim_tcf",
    "StartDate",
)
LOG_SUMMARY_PREFIX_ORDER: tuple[str, ...] = ("-e", "-s")
LOG_SUMMARY_SECOND_PRIORITY_COLUMNS: tuple[str, ...] = (
    "Initialise_RunTime",
    "Final_RunTime",
    "Model_Start_Time",
    "Model_End_Time",
    "TLF_Quadtree_ZC_Cells",
    "TLF_1D_Negative_Depths",
    "TLF_HPC_HCN_Repeated_Timesteps",
    "TLF_HPC_NaN_Repeated_Timesteps",
    "TLF_Warnings_Prior",
    "TLF_Warnings_During",
    "TLF_Checks_Prior",
    "TLF_Checks_During",
    "HPC_Active_2D_Cells",
    "HPC_Sealed_Wall_Cells",
    "HPC_Groundwater_Active_Cells",
    "HPC_Groundwater_Sealed_Wall_Cells",
    "HPC_nWet_Observed_Max",
    "HPC_nWet_Sampled_Records",
    "HPC_Companion_Status",
    "TGC",
    "TBC",
    "ECF",
    "TEF",
    "BC_dbase",
    "TCF",
    "TUFLOW_version",
    "ComputerName",
    "username",
    "EndStatus",
    "AEP",
    "Duration",
    "TP",
)
LOG_SUMMARY_COLUMNS_TO_END: tuple[str, ...] = (
    "orig_TCF_path",
    "orig_log_path",
    "orig_results_path",
    "HPC_Companion_Path",
)


@dataclass(slots=True)
class LogFileProcessingResult:
    """Result payload returned by multiprocessing workers for dashboard progress."""

    logfile: Path
    data_frame: pd.DataFrame
    status: LogSummaryStatus
    detail: str


def process_log_file(logfile: Path, *, include_hpc_companion_metrics: bool = False) -> pd.DataFrame:
    """Processes a single log file and returns a DataFrame with the extracted data.

    This function attempts to:
      1. Read the log file.
      2. Check for simulation completion status (by looking at the end of the file/last 100 lines).
      3. If complete, parse the header lines using `process_top_lines` to extract variables and settings.
      4. Finalize the data dict into a single-row DataFrame.

    Args:
        logfile (Path): Path object to the log file to process.

    Returns:
        pd.DataFrame: DataFrame containing the processed data, or an empty DataFrame on failure/incomplete run.
    """
    return _process_log_file_dataframe(logfile=logfile, include_hpc_companion_metrics=include_hpc_companion_metrics)


def process_log_file_for_dashboard(
    logfile: Path, *, include_hpc_companion_metrics: bool = False
) -> LogFileProcessingResult:
    """Process one log file and return enough metadata to update a live dashboard."""
    try:
        data_frame: pd.DataFrame = (
            _process_log_file_dataframe(logfile=logfile, include_hpc_companion_metrics=True)
            if include_hpc_companion_metrics
            else _process_log_file_dataframe(logfile=logfile)
        )
    except Exception as exc:  # noqa: BLE001 - Return a failed result for this log and keep the batch running.
        logger.exception("Unhandled error while processing {}", logfile)
        return LogFileProcessingResult(
            logfile=logfile,
            data_frame=pd.DataFrame(),
            status="FAIL",
            detail=str(exc),
        )

    if data_frame.empty:
        return LogFileProcessingResult(
            logfile=logfile,
            data_frame=data_frame,
            status="SKIP",
            detail="no completed run data",
        )

    return LogFileProcessingResult(
        logfile=logfile,
        data_frame=data_frame,
        status="OK",
        detail=f"{len(data_frame)} row(s)",
    )


def _attach_hpc_companion_metrics(*, data_frame: pd.DataFrame, logfile_path: Path) -> pd.DataFrame:
    """Add opt-in companion observations only to an already validated TLF row."""
    for field, value in read_hpc_companion_metrics(logfile_path).items():
        data_frame[field] = value
    return data_frame


def _process_log_file_dataframe(logfile: Path, *, include_hpc_companion_metrics: bool = False) -> pd.DataFrame:
    logfile_path: Path = logfile
    sim_complete: int = 0
    success: int = 0
    spec_events: bool = False
    spec_scen: bool = False
    spec_var: bool = False
    data_dict: dict[str, str | float] = {}
    current_section = None

    file_size: int = logfile_path.stat().st_size
    if file_size == 0:
        message = f"Empty TUFLOW log input: {logfile_path}"
        raise ValueError(message)
    is_large_file: bool = file_size > 10 * 1024 * 1024  # 10 MB

    lines, last_lines = get_log_lines(
        logfile_path=logfile_path,
        is_large_file=is_large_file,
    )
    # large file currently does nothing - can be a problem if there are lots of errors logged in the file

    # Preserve file order when scanning for completion markers.

    if not lines and not last_lines:
        # get_log_lines currently logs and returns empty lists on I/O errors.
        # A nonempty file without any readable lines is not an incomplete run.
        if file_size:
            message = f"Could not read nonempty TUFLOW log: {logfile_path}"
            raise OSError(message)
        return pd.DataFrame()

    runcode: str = logfile_path.stem
    relative_logfile_path: Path = convert_to_relative_path(user_path=logfile_path)
    logger.info("Processing {} : {}", runcode, relative_logfile_path)

    logger.debug("search_for_completion: {}", runcode)
    for line in last_lines:
        data_dict, sim_complete, current_section = search_for_completion(
            line=line,
            data_dict=data_dict,
            sim_complete=sim_complete,
            current_section=current_section,
        )
        if sim_complete == 2:
            data_dict["Runcode"] = runcode
            break
    logger.debug("search_for_completion: {}", data_dict)

    if is_complete_tlf(data_dict=data_dict, sim_complete=sim_complete):
        data_dict, success, spec_events, spec_scen, spec_var = process_top_lines(
            logfile_path=logfile_path,
            lines=lines,  # if not is_large_file else [],
            data_dict=data_dict,
            success=success,
            spec_events=spec_events,
            spec_scen=spec_scen,
            spec_var=spec_var,
            is_large_file=is_large_file,
            runcode=runcode,
            relative_logfile_path=relative_logfile_path,
        )
        logger.debug("process_top_lines: {}", data_dict)

        if success == 4:
            df: pd.DataFrame = finalise_data(
                runcode=runcode,
                data_dict=data_dict,
                logfile_path=logfile_path,
            )
            if not df.empty:
                if include_hpc_companion_metrics:
                    df = _attach_hpc_companion_metrics(data_frame=df, logfile_path=logfile_path)
                logger.debug(df.head())
                return df
            message = f"Completed TUFLOW log failed report finalization: {logfile_path}"
            raise ValueError(message)
        message = f"Completed TUFLOW log has incomplete header metadata ({success}/4): {logfile_path}"
        raise ValueError(message)
    logger.warning("{} did not complete, skipping", runcode)
    return pd.DataFrame()


def _discover_logs_for_dashboard(*, root_dir: Path, dashboard: LiveWorkflowDashboard) -> list[Path]:
    """Discover before starting Rich Live, keeping early errors outside its frame."""
    try:
        return discover_log_files(root_dir=root_dir, skip_inaccessible_subdirectories=True)
    except KeyboardInterrupt:
        dashboard.finish(outcome="INTERRUPTED", detail="processing was interrupted")
        raise
    except Exception:
        logger.exception("Log summary discovery failed.")
        dashboard.finish(outcome="FAILED", detail="file discovery failed")
        raise


def create_log_summary_report(
    console_log_level: str | None = None,
    *,
    use_live_dashboard: bool = True,
    live_refresh_per_second: float = 2.0,
    live_max_rows: int = 10,
    log_file: str | None = None,
    file_log_level: str = "INFO",
    include_hpc_companion_metrics: bool = False,
) -> bool:
    """Discover, process, aggregate and export logs; return False on a failed report.

    No files or no completed logs is a non-failure SKIPPED outcome (no output).
    Per-file FAIL results may produce a partial report but never overall success.
    Unexpected infrastructure failures propagate after logging and cleanup.
    """
    # Validate effective settings before discovery or logging side effects.
    dashboard = LiveWorkflowDashboard(
        title="TUFLOW Log Summary",
        subtitle=str(Path.cwd()),
        enabled=use_live_dashboard,
        refresh_per_second=live_refresh_per_second,
        max_rows=live_max_rows,
        columns=LOG_SUMMARY_DASHBOARD_COLUMNS,
        clear_before_exit=True,
    )
    # Choose the concise default only when the caller has not selected a level.
    # A user-supplied INFO/DEBUG override must not be silently reinterpreted.
    console_level = (
        console_log_level if console_log_level is not None else ("SUCCESS" if use_live_dashboard else "INFO")
    )

    with setup_logger(
        console_log_level=console_level,
        log_file=log_file,
        file_log_level=file_log_level,
        console_include_source=False,
        console_in_parent=use_live_dashboard and dashboard.console.is_terminal,
    ) as log_queue:
        # Discover before starting Rich Live: an unreadable folder must not
        # leave a partial dashboard frame in the terminal on early failure.
        logger.info("Starting log file processing...")
        logger.info("Built and tested with modern TUFLOW logs; older completed logs use compatibility parsing.")
        root_dir: Path = Path.cwd()
        files: list[Path] = _discover_logs_for_dashboard(root_dir=root_dir, dashboard=dashboard)

        logger.info("Found {} log files.", len(files))
        if not files:
            logger.warning("No log files found to process.")
            dashboard.finish(outcome="SKIPPED", detail="0 completed run(s)")
            return True

        dashboard.set_phase("Processing")
        with dashboard, log_queue.drain_console_on_exit():
            try:
                processing_results: list[LogFileProcessingResult] = []
                if not files:
                    logger.warning("No log files found to process.")
                else:
                    processing_results = process_log_files(
                        files=files,
                        root_dir=root_dir,
                        use_live_dashboard=use_live_dashboard,
                        live_refresh_per_second=live_refresh_per_second,
                        live_max_rows=live_max_rows,
                        log_queue=log_queue,
                        console_log_level=console_level,
                        dashboard=dashboard,
                        include_hpc_companion_metrics=include_hpc_companion_metrics,
                    )

                dashboard.set_phase("Aggregating")
                successful_runs = _count_successful_results(processing_results=processing_results)
                failed_runs = sum(result.status == "FAIL" for result in processing_results)
                merged_df: pd.DataFrame = build_log_summary_dataframe(
                    files=files,
                    processing_results=processing_results,
                )
                if merged_df.empty:
                    logger.warning("No completed logs found - no output generated.")
                    outcome = "FAILED" if failed_runs else "SKIPPED"
                else:
                    dashboard.set_phase("Exporting")
                    try:
                        ExcelExporter().save_to_excel(
                            data_frame=merged_df,
                            file_name_prefix="ModellingLog",
                            sheet_name="Log Summary",
                            include_data_dictionary=True,
                            data_dictionary_metadata={"Workflow": "TUFLOW log summary"},
                        )
                    except Exception:  # noqa: BLE001 - Mark the export failed and report the backend traceback.
                        logger.exception("Error during merging/saving DataFrames")
                        dashboard.finish(outcome="FAILED", detail="report export failed")
                        return False
                    outcome = "FAILED" if failed_runs else "SUCCESS"
                    if outcome == "SUCCESS":
                        if not use_live_dashboard:
                            logger.success("Log summary report exported successfully.")
                    else:
                        logger.error("{} log(s) failed; exported report contains only completed runs.", failed_runs)

                if not use_live_dashboard:
                    logger.success("Number of successful runs: {}", successful_runs)
                dashboard.set_phase("Complete")
                dashboard.finish(outcome=outcome, detail=f"{successful_runs} completed run(s)")
                return outcome != "FAILED"
            except KeyboardInterrupt:
                dashboard.finish(outcome="INTERRUPTED", detail="processing was interrupted")
                raise
            except Exception:
                logger.exception("Log summary workflow failed before completion.")
                dashboard.finish(outcome="FAILED", detail="processing or aggregation failed")
                raise


def discover_log_files(*, root_dir: Path, skip_inaccessible_subdirectories: bool = False) -> list[Path]:
    files = find_files_parallel(
        root_dirs=[root_dir],
        patterns="*.tlf",
        excludes=["*.hpc.tlf", "*.gpu.tlf"],
        skip_inaccessible_subdirectories=skip_inaccessible_subdirectories,
    )
    # A zero-byte file matches the requested input format but cannot be parsed.
    for logfile in files:
        if logfile.stat().st_size == 0:
            message = f"Empty TUFLOW log input: {logfile}"
            raise OSError(message)
    return files


def process_log_files(
    *,
    files: list[Path],
    root_dir: Path,
    use_live_dashboard: bool,
    live_refresh_per_second: float,
    live_max_rows: int,
    log_queue: LogQueue | None,
    console_log_level: str,
    dashboard: LiveWorkflowDashboard | None = None,
    include_hpc_companion_metrics: bool = False,
) -> list[LogFileProcessingResult]:
    pool_size = calculate_pool_size(num_files=len(files))
    logger.debug("Log summary selected console level: {}", console_log_level)
    logger.info(f"Processing {len(files)} files using {pool_size} processes.")

    if dashboard is None:
        dashboard = LiveWorkflowDashboard(
            title="TUFLOW Log Summary",
            subtitle=str(root_dir),
            enabled=use_live_dashboard,
            refresh_per_second=live_refresh_per_second,
            max_rows=live_max_rows,
            columns=LOG_SUMMARY_DASHBOARD_COLUMNS,
            clear_before_exit=True,
        )
    # Shared file-workflow metadata is fetched in the background, never here.
    dashboard.set_tasks(labels=[_format_dashboard_label(logfile=file) for file in files])
    dashboard.set_metrics([WorkflowMetric(label="Workers", value=pool_size)])

    # LogSummary owns TLF parsing and result shaping; the shared helper
    # owns serial/process-pool execution and dashboard state updates.
    processing_results: list[LogFileProcessingResult] = run_dashboard_workflow(
        items=files,
        process_item=(
            partial(process_log_file_for_dashboard, include_hpc_companion_metrics=True)
            if include_hpc_companion_metrics
            else process_log_file_for_dashboard
        ),
        dashboard=dashboard,
        pool_size=pool_size,
        status_for_result=_dashboard_status,
        detail_for_result=_dashboard_detail,
        log_queue=log_queue,
        worker_log_level=None,  # Preserve the least restrictive configured sink, including DEBUG files.
        max_start_events=max(pool_size * 2, live_max_rows),
    )
    _log_processing_results(processing_results=processing_results)
    if log_queue is not None and use_live_dashboard:
        # All processing workers have exited. Let Rich print the queued INFO
        # lines above the dashboard before aggregation/export replaces its phase.
        log_queue.flush_console()
    return processing_results


def build_log_summary_dataframe(
    *,
    files: list[Path],
    processing_results: list[LogFileProcessingResult],
) -> pd.DataFrame:
    if files:
        file_indexes = {file: index for index, file in enumerate(files, start=1)}
        processing_results.sort(key=lambda result: file_indexes[result.logfile])

    results: list[pd.DataFrame] = [result.data_frame for result in processing_results if not result.data_frame.empty]
    if not results:
        return pd.DataFrame()

    merged_df: pd.DataFrame = merge_and_sort_data(frames=results, sort_column="StartDate")
    return _reorder_log_summary_columns(data_frame=merged_df)


def _reorder_log_summary_columns(*, data_frame: pd.DataFrame) -> pd.DataFrame:
    return reorder_columns(
        data_frame=data_frame,
        prioritized_columns=list(LOG_SUMMARY_PRIORITIZED_COLUMNS),
        prefix_order=list(LOG_SUMMARY_PREFIX_ORDER),
        second_priority_columns=list(LOG_SUMMARY_SECOND_PRIORITY_COLUMNS),
        columns_to_end=list(LOG_SUMMARY_COLUMNS_TO_END),
    )


def _count_successful_results(*, processing_results: list[LogFileProcessingResult]) -> int:
    return sum(result.status == "OK" and not result.data_frame.empty for result in processing_results)


def _format_dashboard_label(*, logfile: Path) -> str:
    try:
        return str(logfile.relative_to(Path.cwd()))
    except ValueError:
        return str(logfile)


def _log_processing_results(*, processing_results: list[LogFileProcessingResult]) -> None:
    for result in processing_results:
        relative_logfile_path: str = _format_dashboard_label(logfile=result.logfile)
        if result.status == "OK":
            logger.info("Completed {}", relative_logfile_path)
        elif result.status == "SKIP":
            logger.warning("Skipped {}: {}", relative_logfile_path, result.detail)
        else:
            logger.error("Failed {}: {}", relative_logfile_path, result.detail)


def _dashboard_status(result: LogFileProcessingResult) -> WorkflowStatus:
    return result.status


def _dashboard_detail(result: LogFileProcessingResult) -> str:
    return result.detail


def _format_bytes(size_bytes: int) -> str:  # pyright: ignore[reportUnusedFunction] - retained for legacy tests
    value: float = float(size_bytes)
    for unit in ("B", "KB", "MB", "GB"):
        if value < 1024 or unit == "GB":
            return f"{value:.1f} {unit}" if unit != "B" else f"{size_bytes} B"
        value /= 1024
    return f"{size_bytes} B"


# Preserve imports in existing project scripts.
main_processing = create_log_summary_report

if __name__ == "__main__":
    create_log_summary_report(console_log_level="DEBUG")
