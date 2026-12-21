# ryan_library/orchestrators/tuflow/peak_check_po_csvs.py
"""Peak checks for TUFLOW PO timeseries CSVs.

This module scans PO CSVs, identifies peak timing relative to the end of the series,
and exports a summary table.
"""

from __future__ import annotations

__lazy_modules__: list[str] = ["pandas"]

import concurrent.futures as cf
import json
from collections import Counter
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Literal
from uuid import uuid4

from loguru import logger
from pandas import DataFrame

from ryan_library.functions.dashboard_workflow import await_future_with_dashboard_refresh
from ryan_library.functions.excel_export import ExcelExporter
from ryan_library.functions.live_dashboard import LiveWorkflowDashboard, WorkflowColumn, WorkflowStatus
from ryan_library.functions.loguru_helpers import LogQueue, setup_logger, worker_initializer
from ryan_library.functions.tuflow.po_timeseries_checks import (
    MALFORMED_INPUT_STATUSES,
    PeakCheckConfig,
    PeakCheckResult,
    add_missing_po_locations,
    analyze_peak_csv,
    collect_po_csv_files,
    describe_invalid_input,
    flatten_peak_results,
    order_dataframe_columns,
)


class _PeakWorkerError(RuntimeError):
    """Carry the exact failing input across a spawned/chunked process pool."""

    def __init__(self, path: str, reason: str) -> None:
        self.path = path
        self.reason = reason
        # Preserve constructor arguments for multiprocessing exception pickling.
        super().__init__(path, reason)

    def __str__(self) -> str:
        return f"{self.path}: {self.reason}"


def _analyze_peak_worker(path_str: str, config: PeakCheckConfig) -> list[dict[str, object]]:
    path = Path(path_str)
    try:
        results: list[PeakCheckResult] = analyze_peak_csv(path=path, config=config)
        return flatten_peak_results(results=results)
    except Exception as exc:
        # A chunked map failure cannot be attributed using the parent iterator index.
        logger.exception("Failed to analyse CSV input {}", path)
        raise _PeakWorkerError(path_str, f"{type(exc).__name__}: {exc}") from exc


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


def _append_failure_record(
    *,
    record_path: Path | None,
    output_dir: Path | None,
    file_path: Path,
    reason: str,
    index: int | None,
) -> Path:
    """Append one failure in the parent, closing/flushing the file before returning."""
    if record_path is None:
        directory = (output_dir if output_dir is not None else Path.cwd()).absolute()
        directory.mkdir(parents=True, exist_ok=True)
        record_path = directory / f"po_peak_failures_{uuid4().hex}.jsonl"
        mode: Literal["x", "a"] = "x"
    else:
        mode = "a"
    record = {"index": index, "path": str(file_path.absolute()), "reason": reason}
    with record_path.open(mode, encoding="utf-8", newline="\n") as stream:
        stream.write(json.dumps(record, ensure_ascii=False) + "\n")
    return record_path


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


def _process_files(
    *,
    files: Sequence[Path],
    config: PeakCheckConfig,
    max_workers: int | None,
    chunksize: int,
    log_queue: LogQueue,
    dashboard: LiveWorkflowDashboard,
    live_refresh_per_second: float,
    record_failure: Callable[[Path, str, int | None], None],
    required_po_locations: Sequence[str],
) -> tuple[list[dict[str, object]], Counter[WorkflowStatus]]:
    """Collect ordered results and persist failures in the coordinator."""
    all_rows: list[dict[str, object]] = []
    status_counts: Counter[WorkflowStatus] = Counter()
    # Keep ProcessPoolExecutor.map's ordered/chunked output contract,
    # but wait on its blocking iterator in one helper thread so this
    # coordinator can refresh Rich while a slow CSV is still running.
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
                _analyze_peak_worker,
                (str(path) for path in files),
                (config for _ in files),
                chunksize=chunksize,
            )
        )
        for index in range(1, len(files) + 1):
            dashboard.mark_running(index=index)
            dashboard.refresh(force=True)
            pending = waiter.submit(next, rows_iter)
            try:
                rows = await_future_with_dashboard_refresh(
                    future=pending,
                    dashboard=dashboard,
                    refresh_per_second=live_refresh_per_second,
                )
            except _PeakWorkerError as exc:
                failed_path = Path(exc.path)
                failed_index = next((i for i, path in enumerate(files, 1) if path == failed_path), None)
                record_failure(failed_path, exc.reason, failed_index)
                if failed_index is not None:
                    dashboard.mark_finished(index=failed_index, status="FAIL", detail=exc.reason)
                raise
            add_missing_po_locations(
                rows,
                path=files[index - 1],
                required=required_po_locations,
                case_sensitive=config.location_case_sensitive,
            )
            status = _file_outcome(rows)
            status_counts[status] += 1
            detail = _file_detail(rows=rows, file_path=files[index - 1], status=status)
            if status == "FAIL":
                record_failure(files[index - 1], detail, index)
            dashboard.mark_finished(index=index, status=status, detail=detail)
            all_rows.extend(rows)
    return all_rows, status_counts


def _failure_summary(detail: str, failure_record: Path | None) -> str:
    if failure_record is None:
        return detail
    return f"{detail}; full failure record: {failure_record}"


def _log_workflow_failure(failure_record: Path | None) -> None:
    """Keep the durable record pointer in the final error even without a dashboard."""
    if failure_record is None:
        logger.exception("PO peak-check workflow failed.")
    else:
        logger.exception("PO peak-check workflow failed. Full failure record: {}", failure_record)


def main_processing(
    *,
    paths_to_process: Sequence[Path],
    csv_glob: str = "**/*_PO.csv",
    datatype_include: Sequence[str] = ("Flow",),
    datatype_case_sensitive: bool = False,
    location_include: Sequence[str] = (),
    location_exclude: Sequence[str] = (),
    location_case_sensitive: bool = False,
    required_po_locations: Sequence[str] = (),
    warn_2hours: float = 2.0,
    warn_1hour: float = 1.0,
    flat_tol: float = 1e-6,
    max_workers: int | None = None,
    chunksize: int = 1,
    console_log_level: str = "INFO",
    output_dir: Path | None = None,
    export_mode: Literal["excel", "parquet", "both"] = "excel",
    use_live_dashboard: bool = True,
    live_refresh_per_second: float = 2.0,
    live_max_rows: int = 10,
) -> bool:
    """Run peak checks for PO timeseries CSV files and export a summary.

    Args:
        paths_to_process: Directories to scan for PO CSVs.
        csv_glob: Glob pattern to match PO CSV files.
        datatype_include: Measurement types to include (e.g., "Flow").
        datatype_case_sensitive: Whether datatype filtering is case-sensitive.
        location_include: Optional location allow-list.
        location_exclude: Optional location block-list.
        location_case_sensitive: Whether location filtering and required names are case-sensitive.
        required_po_locations: Names required in each PO file after all filters. Empty disables
            this check. One matching selected datatype is sufficient. Does not check sample quality.
        warn_2hours: Threshold (hours) for WARN_2H.
        warn_1hour: Threshold (hours) for WARN_1H.
        flat_tol: Tolerance for treating peak deviations as flat.
        max_workers: Process pool size for parallel analysis.
        chunksize: Task chunk size for the process pool.
        console_log_level: Loguru console log level.
        output_dir: Optional output directory for exports.
        export_mode: "excel", "parquet", or "both".
    """
    config = PeakCheckConfig(
        datatype_include=datatype_include,
        datatype_case_sensitive=datatype_case_sensitive,
        location_include=location_include,
        location_exclude=location_exclude,
        location_case_sensitive=location_case_sensitive,
        warn_2hours=warn_2hours,
        warn_1hour=warn_1hour,
        flat_tol=flat_tol,
    )

    dashboard = LiveWorkflowDashboard(
        title="TUFLOW PO Peak Checks",
        subtitle="PO CSV timeseries",
        enabled=use_live_dashboard,
        refresh_per_second=live_refresh_per_second,
        max_rows=live_max_rows,
        columns=_QA_DASHBOARD_COLUMNS,
        clear_before_exit=True,
    )
    failure_record: Path | None = None

    def record_failure(file_path: Path, reason: str, index: int | None) -> None:
        nonlocal failure_record
        first_failure = failure_record is None
        failure_record = _append_failure_record(
            record_path=failure_record,
            output_dir=output_dir,
            file_path=file_path,
            reason=reason,
            index=index,
        )
        dashboard.set_failure_record_path(failure_record, refresh=False)
        if first_failure:
            logger.error("Full PO input failure record: {}", failure_record)

    with setup_logger(
        console_log_level=console_log_level,
        console_in_parent=use_live_dashboard and dashboard.console.is_terminal,
    ) as log_queue:
        with dashboard, log_queue.drain_console_on_exit():
            try:
                dashboard.set_phase("Discovering")
                files: list[Path] = collect_po_csv_files(paths_to_process=paths_to_process, csv_glob=csv_glob)
                dashboard.set_tasks(labels=[file.name for file in files], files=files)
                if not files:
                    detail = (
                        f"No PO files selected for required locations: {', '.join(required_po_locations)}"
                        if required_po_locations
                        else "No matching PO CSV files."
                    )
                    logger.log("ERROR" if required_po_locations else "INFO", "{}", detail)
                    dashboard.finish(outcome="FAILED" if required_po_locations else "SKIPPED", detail=detail)
                    return not required_po_locations

                logger.info("Processing {} PO CSV file(s) for peak checks.", len(files))
                dashboard.set_phase("Processing")
                all_rows, status_counts = _process_files(
                    files=files,
                    config=config,
                    max_workers=max_workers,
                    chunksize=chunksize,
                    log_queue=log_queue,
                    dashboard=dashboard,
                    live_refresh_per_second=live_refresh_per_second,
                    record_failure=record_failure,
                    required_po_locations=required_po_locations,
                )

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
                    "peak_kind",
                    "peak_value",
                    "peak_time",
                    "end_time",
                    "hours_from_end",
                    "start_value",
                    "end_value",
                    "end_minus_start",
                    "peak_above_start",
                    "end_pct_of_peak",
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
                out_df: DataFrame = order_dataframe_columns(df=out_df, first_cols=first_cols)

                dashboard.set_phase("Exporting")
                ExcelExporter().save_to_excel(
                    data_frame=out_df,
                    file_name_prefix="peaks_summary",
                    sheet_name="Summary",
                    output_directory=output_dir,
                    export_mode=export_mode,
                    parquet_compression="gzip",
                    include_data_dictionary=True,
                    data_dictionary_metadata={"Workflow": "Timeseries peak checks"},
                )
                logger.info("Peak summary export complete.")

                if status_counts["FAIL"]:
                    logger.error(
                        "{} input file(s) failed validation; diagnostic rows were retained in the report. "
                        "Full failure record: {}",
                        status_counts["FAIL"],
                        failure_record,
                    )
                    dashboard.finish(
                        outcome="FAILED",
                        detail=(
                            f"{status_counts['FAIL']} failed file(s); partial report exported; "
                            f"full failure record: {failure_record}"
                        ),
                    )
                    return False
                if not status_counts["OK"]:
                    dashboard.finish(outcome="SKIPPED", detail="diagnostic-only report exported")
                    return True

                dashboard.finish(outcome="SUCCESS", detail=f"{len(all_rows)} checked row(s) exported")
                return True
            except KeyboardInterrupt:
                detail = "processing interrupted"
                if failure_record is not None:
                    detail += f"; full failure record: {failure_record}"
                    logger.error("Processing interrupted; full failure record: {}", failure_record)
                dashboard.finish(outcome="INTERRUPTED", detail=detail)
                raise
            except Exception:
                detail = _failure_summary("processing or export failed", failure_record)
                _log_workflow_failure(failure_record)
                dashboard.finish(outcome="FAILED", detail=detail)
                raise
