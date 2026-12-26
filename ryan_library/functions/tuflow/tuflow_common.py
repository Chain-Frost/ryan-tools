# ryan_library/functions/tuflow/tuflow_common.py
from __future__ import annotations

import multiprocessing.pool as multiprocessing_pool
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, field
from multiprocessing import Pool
from pathlib import Path
from typing import cast

from loguru import logger

from ryan_library.classes.suffixes_and_dtypes import SuffixesConfig
from ryan_library.classes.tuflow_string_classes import TuflowStringParser
from ryan_library.functions.dashboard_workflow import WorkflowItemOutcome, run_dashboard_workflow_report
from ryan_library.functions.file_utils import (
    find_files_parallel,
    is_non_zero_file,
)
from ryan_library.functions.live_dashboard import LiveWorkflowDashboard, WorkflowColumn, WorkflowMetric, WorkflowStatus
from ryan_library.functions.loguru_helpers import LogQueue, finish_worker_pool, worker_initializer
from ryan_library.functions.multiprocessing_helpers import calculate_pool_size
from ryan_library.functions.tuflow.wrapper_helpers import validate_discovery_settings
from ryan_library.processors.tuflow.base_processor import BaseProcessor
from ryan_library.processors.tuflow.processor_collection import ProcessorCollection

from ...processors.tuflow.other_processors import POProcessor

MaybeEncodingError: type[Exception] = cast(
    "type[Exception]",
    multiprocessing_pool.MaybeEncodingError,  # pyright: ignore[reportUnknownMemberType, reportAttributeAccessIssue]
)


TUFLOW_CSV_DASHBOARD_COLUMNS: tuple[WorkflowColumn, ...] = (
    WorkflowColumn(header="#", source="index", justify="right", no_wrap=True),
    WorkflowColumn(header="State", source="status", no_wrap=True),
    WorkflowColumn(header="Duration", source="duration", no_wrap=True),
    WorkflowColumn(header="CSV file", source="label", no_wrap=True, overflow="ellipsis"),
    WorkflowColumn(header="Detail", source="detail", no_wrap=True, overflow="ellipsis"),
)


@dataclass(slots=True)
class FileBatchProgress:
    """Optional, display-independent accounting for unique final file outcomes."""

    scheduled: int = 0
    succeeded: int = 0
    skipped: int = 0
    failed: int = 0
    failed_inputs: list[tuple[Path, str]] = field(default_factory=lambda: cast("list[tuple[Path, str]]", []))

    def reset(self, scheduled: int) -> None:
        """Reset after an infrastructure retry, avoiding duplicate completions."""
        self.scheduled = scheduled
        self.succeeded = self.skipped = self.failed = 0
        self.failed_inputs.clear()

    def observe(self, status: WorkflowStatus) -> None:
        """Record one terminal outcome, without changing result selection."""
        if status == "OK":
            self.succeeded += 1
        elif status == "SKIP":
            self.skipped += 1
        elif status == "FAIL":
            self.failed += 1

    @property
    def completed(self) -> int:
        return self.succeeded + self.skipped + self.failed


@dataclass
class CombinationRun:
    """Optional accounting for a result combination, independent of the dashboard."""

    discovered: int | None = None
    progress: FileBatchProgress = field(default_factory=FileBatchProgress)
    outputs: tuple[Path, ...] = ()


def _result_status(processor: BaseProcessor | None) -> WorkflowStatus:
    """Classify only; adding processors retains the existing collection rules."""
    if processor is None:
        return "FAIL"
    if getattr(processor, "input_health", "OK") in {"INVALID", "IO_FAILURE", "INCOMPLETE"}:
        return "FAIL"
    if processor.df.empty and getattr(processor, "filtered_empty", False):
        return "SKIP"
    if not processor.processed:
        return "FAIL"
    if processor.df.empty:
        return "SKIP"
    return "OK"


def _dashboard_process_file(
    request: tuple[Path, Mapping[str, Collection[str]] | Collection[str] | None, bool],
) -> BaseProcessor | None:
    """Spawn-importable adapter using the same process_file as the legacy pool."""
    file_path, filters, include_path_columns = request
    return process_file(
        file_path=file_path,
        entity_filters=filters,
        include_path_columns=include_path_columns,
    )


def _dashboard_status(processor: BaseProcessor | None) -> WorkflowStatus:
    return _result_status(processor)


def _failure_reason(processor: BaseProcessor | None, error: BaseException | None = None) -> str:
    """Provide failure details without rereading the input."""
    if error is not None:
        return f"{type(error).__name__}: {error}"
    if processor is None:
        return "processor returned no usable result (see earlier parser diagnostics)"
    health = getattr(processor, "input_health", "OK")
    if health in {"INVALID", "IO_FAILURE", "INCOMPLETE"}:
        raw_rejected: object = getattr(processor, "rejection_reasons", None)
        if isinstance(raw_rejected, dict) and raw_rejected:
            rejected = cast("dict[str, int]", raw_rejected)
            counts = ", ".join(f"{reason}={count}" for reason, count in sorted(rejected.items()))
            return f"{health} ({counts})"
        return f"{health} input"
    if not processor.processed:
        return "processing did not complete"
    return "no usable result"


def require_valid_result(file_path: Path, processor: BaseProcessor | None) -> BaseProcessor:
    """Apply the report failure rules to a strict load, including rejection diagnostics."""
    if processor is None or _result_status(processor) == "FAIL":
        message = f"Unable to load TUFLOW result: {file_path} ({_failure_reason(processor)})"
        raise ValueError(message)
    return processor


def _dashboard_detail(processor: BaseProcessor | None) -> str:
    status = _result_status(processor)
    if status == "SKIP" and processor is not None and getattr(processor, "filtered_empty", False):
        return "no matching locations"
    if status == "FAIL":
        return _failure_reason(processor)
    return {"OK": "processed", "SKIP": "empty result"}[status]


def _record_file_outcome(
    *,
    status: WorkflowStatus,
    progress: FileBatchProgress | None,
    dashboard: LiveWorkflowDashboard | None,
    file_path: Path | None = None,
    failure_reason: str = "",
) -> None:
    if status == "FAIL" and file_path is not None:
        reason = failure_reason or "processing failed"
        logger.error("TUFLOW input failed: {} ({})", file_path, reason)
        if progress is not None:
            progress.failed_inputs.append((file_path, reason))
    if progress is not None:
        progress.observe(status)
        if dashboard is not None:
            dashboard.set_metrics(
                [
                    WorkflowMetric(
                        label="Files finished", value=progress.completed, total=progress.scheduled, unit="files"
                    )
                ]
            )


def log_failed_inputs(*, progress: FileBatchProgress, context: str) -> None:
    """Print full source paths before refusing an incomplete report."""
    for file_path, reason in progress.failed_inputs:
        logger.error("{}: failed input {} ({})", context, file_path, reason)
    unattributed = progress.failed - len(progress.failed_inputs)
    if unattributed > 0:
        logger.error("{}: {} failed input(s) without a path; inspect worker logs.", context, unattributed)
    missing = progress.scheduled - progress.completed
    if missing > 0:
        logger.error("{}: {} input(s) returned no outcome; report not exported.", context, missing)


def collect_files(
    paths_to_process: Iterable[Path],
    include_data_types: Iterable[str],
    suffixes_config: SuffixesConfig,
) -> list[Path]:
    """Return matching nonempty files; raise on invalid or incomplete discovery.

    A valid directory with no matching files returns [] (an intentional skip).
    Missing roots, unsupported types, zero-byte files and traversal errors do not
    appear as a complete empty batch or as a partial successful batch.
    """
    normalized_roots: list[Path] = list(dict.fromkeys(Path(path).expanduser().absolute() for path in paths_to_process))
    deduped_types: list[str] = list(dict.fromkeys(include_data_types))
    data_map: dict[str, list[str]] = suffixes_config.invert_suffix_to_type()
    validate_discovery_settings(
        paths_to_process=normalized_roots,
        selected_data_types=deduped_types,
        accepted_data_types=data_map.keys(),
        context="TUFLOW file discovery",
    )
    suffixes: list[str] = []
    for data_type in deduped_types:
        configured = data_map[data_type]
        if not configured:
            message = f"TUFLOW file discovery: no suffixes configured for {data_type!r}"
            raise ValueError(message)
        suffixes.extend(configured)

    patterns: list[str] = [f"*{suffix}" for suffix in dict.fromkeys(suffixes)]
    logger.debug("Collecting files with patterns: {}", patterns)
    files: list[Path] = find_files_parallel(root_dirs=normalized_roots, patterns=patterns)
    logger.debug("Found {} matching files before validation.", len(files))

    # A generic pattern such as *_MB.csv also matches the more specific *_1d_MB.csv.
    # Match the factory's first registered suffix before checking file availability:
    # an unrequested zero-byte companion must not fail an otherwise valid batch.
    canonical_suffixes: tuple[tuple[str, str], ...] = tuple(
        (suffix.lower(), data_type) for data_type, type_suffixes in data_map.items() for suffix in type_suffixes
    )
    selected_types = set(deduped_types)
    filtered_files: list[Path] = []
    for file_path in dict.fromkeys(files):
        lower_name = file_path.name.lower()
        canonical_type = next(
            (data_type for suffix, data_type in canonical_suffixes if lower_name.endswith(suffix)), None
        )
        if canonical_type is not None and canonical_type not in selected_types:
            logger.debug("Skipping unselected canonical type '{}' for {}", canonical_type, file_path)
            continue
        if not is_non_zero_file(file_path):
            message = f"TUFLOW file discovery: matched input empty, unavailable or unreadable: {file_path}"
            raise OSError(message)
        filtered_files.append(file_path)
    return filtered_files


def _summarize_file_batch(file_list: list[Path]) -> tuple[int, int, Path | None, int]:  # pyright: ignore[reportUnusedFunction] - retained for legacy callers/tests
    """Return count, total bytes, largest path, largest size for ``file_list``."""
    total_bytes: int = 0
    largest_file: Path | None = None
    largest_bytes: int = 0
    for path in file_list:
        try:
            size = path.stat().st_size
        except OSError:
            size = 0
        total_bytes += size
        if size > largest_bytes:
            largest_bytes = size
            largest_file = path
    return len(file_list), total_bytes, largest_file, largest_bytes


def _format_bytes(size: int) -> str:  # pyright: ignore[reportUnusedFunction] - retained for legacy callers/tests
    """Convert ``size`` to a human-readable string."""
    if size <= 0:
        return "0 B"
    units: tuple[str, ...] = ("B", "KB", "MB", "GB", "TB", "PB")
    idx: int = 0
    value: float = float(size)
    while value >= 1024 and idx < len(units) - 1:
        value /= 1024
        idx += 1
    return f"{value:.1f} {units[idx]}"


def _resolve_entity_filter_for_file(
    file_path: Path, entity_filters: Mapping[str, Collection[str]] | Collection[str] | None
) -> Collection[str] | None:
    """Select the appropriate entity filter for a given file based on its data type."""
    if entity_filters is None:
        return None

    if isinstance(entity_filters, Mapping):
        mapped_filters: Mapping[str, Collection[str]] = cast("Mapping[str, Collection[str]]", entity_filters)
        parser = TuflowStringParser(file_path=file_path)
        data_type: str | None = parser.data_type
        if not data_type:
            return None
        return mapped_filters.get(data_type) or mapped_filters.get(data_type.lower())

    if isinstance(entity_filters, str):
        return [entity_filters]

    return entity_filters


def process_file(
    file_path: Path,
    entity_filters: Mapping[str, Collection[str]] | Collection[str] | None = None,
    include_path_columns: bool = True,
) -> BaseProcessor | None:
    try:
        entity_filter: Collection[str] | None = _resolve_entity_filter_for_file(
            file_path=file_path, entity_filters=entity_filters
        )
        proc: BaseProcessor = BaseProcessor.from_file(
            file_path=file_path,
            entity_filter=entity_filter,
            include_path_columns=include_path_columns,
        )
        if entity_filter and isinstance(proc, POProcessor):
            proc.process(retain_raw=False)
        else:
            proc.process()
        if getattr(proc, "filtered_empty", False):
            logger.debug("{}: Valid input excluded by location filter.", proc.log_path)
        elif not proc.validate_data():
            logger.warning("Validation failed {}", proc.log_path)
            proc.discard_raw_dataframe()
            return None
        else:
            logger.debug("Processed {}", proc.log_path)
        proc.discard_raw_dataframe()
        return proc
    except Exception:
        try:
            log_path = str(file_path.absolute().relative_to(Path.cwd().absolute()))
        except ValueError:
            log_path = str(file_path)
        logger.exception(f"Error processing {log_path}")
        return None


def process_files_in_parallel(
    file_list: list[Path],
    log_queue: LogQueue,
    log_level: str = "INFO",
    entity_filters: Mapping[str, Collection[str]] | Collection[str] | None = None,
    *,
    include_path_columns: bool = True,
    dashboard: LiveWorkflowDashboard | None = None,
    batch_progress: FileBatchProgress | None = None,
    max_workers: int | None = None,
) -> ProcessorCollection:
    # log_level is retained for caller compatibility. The queue carries
    # the lowest capture level required by its independently filtered sinks.
    del log_level
    size: int = calculate_pool_size(num_files=len(file_list))
    if max_workers is not None:
        if type(max_workers) is not int or max_workers < 1:
            msg = "max_workers must be a positive integer."
            raise ValueError(msg)
        size = min(size, max_workers)
    logger.info("Spawning pool with {} workers", size)
    # File sizes are optional background dashboard metadata; avoid a blocking
    # stat sweep of cold/network inputs before processing can start.
    file_count = len(file_list)
    logger.info("Preparing to process {} files.", file_count)
    dataset_summary: str = f"{file_count} files"

    progress = (
        batch_progress if batch_progress is not None else (FileBatchProgress() if dashboard is not None else None)
    )
    if progress is not None:
        progress.reset(scheduled=len(file_list))
    if dashboard is not None:
        dashboard.set_tasks(labels=[path.name for path in file_list], files=file_list)
        dashboard.set_metrics([WorkflowMetric(label="Files finished", value=0, total=len(file_list), unit="files")])

    if size <= 1:
        logger.info("Pool size is 1; processing files sequentially.")
        return _process_files_serially(
            file_list=file_list,
            entity_filters=entity_filters,
            include_path_columns=include_path_columns,
            dashboard=dashboard,
            batch_progress=progress,
        )

    try:
        if dashboard is not None:
            # Reuse the foundation adapter for incremental results and worker
            # diagnostics. File content is not read again for presentation.
            requests = [(path, entity_filters, include_path_columns) for path in file_list]

            def on_outcome(outcome: WorkflowItemOutcome[BaseProcessor | None]) -> None:
                processor = outcome.result if outcome.has_result else None
                reason = _failure_reason(processor, outcome.error) if outcome.status == "FAIL" else ""
                _record_file_outcome(
                    status=outcome.status,
                    progress=progress,
                    dashboard=dashboard,
                    file_path=file_list[outcome.index - 1],
                    failure_reason=reason,
                )

            report = run_dashboard_workflow_report(
                items=requests,
                process_item=_dashboard_process_file,
                dashboard=dashboard,
                pool_size=size,
                status_for_result=_dashboard_status,
                detail_for_result=_dashboard_detail,
                log_queue=log_queue,
                on_outcome=on_outcome,
            )
            coll = ProcessorCollection()
            for proc in report.results:
                if proc and proc.processed:
                    coll.add_processor(processor=proc)
            return coll

        # An explicit worker cap also bounds each pending result window.
        # Keep existing scheduling by default until window throughput is measured.
        # The collection still retains its successful frames; this is not a
        # bounded-memory replacement for partitioned full-series output.
        with Pool(processes=size, initializer=worker_initializer, initargs=(log_queue,)) as pool:
            coll = ProcessorCollection()
            window_size = 2 * size if max_workers is not None else max(len(file_list), 1)
            for start in range(0, len(file_list), window_size):
                window = file_list[start : start + window_size]
                task_args = [(path, entity_filters, include_path_columns) for path in window]
                for file_path, proc in zip(window, pool.starmap(func=process_file, iterable=task_args), strict=True):
                    if progress is not None:
                        status = _result_status(proc)
                        _record_file_outcome(
                            status=status,
                            progress=progress,
                            dashboard=None,
                            file_path=file_path,
                            failure_reason=_failure_reason(proc) if status == "FAIL" else "",
                        )
                    if proc and proc.processed:
                        coll.add_processor(processor=proc)
            # Flush worker log feeders before Pool.__exit__ can terminate them.
            finish_worker_pool(pool, log_queue)
            return coll
    except (MaybeEncodingError, OSError) as exc:
        logger.warning(
            "Multiprocessing could not return results ({}). Falling back to sequential execution. Dataset footprint: {}",
            exc,
            dataset_summary,
        )

    # The complete original input list is retried, just as before. Reset
    # display counters and rows so partially returned attempts are not counted.
    if progress is not None:
        progress.reset(scheduled=len(file_list))
    if dashboard is not None:
        dashboard.set_phase("Processing (serial fallback)")
        dashboard.set_tasks(labels=[path.name for path in file_list], files=file_list)
        dashboard.set_metrics([WorkflowMetric(label="Files finished", value=0, total=len(file_list), unit="files")])
    return _process_files_serially(
        file_list=file_list,
        entity_filters=entity_filters,
        include_path_columns=include_path_columns,
        dashboard=dashboard,
        batch_progress=progress,
    )


def _process_files_serially(
    file_list: list[Path],
    entity_filters: Mapping[str, Collection[str]] | Collection[str] | None = None,
    *,
    include_path_columns: bool = True,
    dashboard: LiveWorkflowDashboard | None = None,
    batch_progress: FileBatchProgress | None = None,
) -> ProcessorCollection:
    logger.info("Processing {} files sequentially.", len(file_list))
    coll = ProcessorCollection()
    for index, file_path in enumerate(file_list, start=1):
        if dashboard is not None:
            dashboard.mark_running(index=index, refresh=False)
            # Live has no refresh thread, so render before the blocking read.
            dashboard.refresh(force=True)
        proc: BaseProcessor | None = process_file(
            file_path=file_path,
            entity_filters=entity_filters,
            include_path_columns=include_path_columns,
        )
        status = _result_status(proc)
        _record_file_outcome(
            status=status,
            progress=batch_progress,
            dashboard=dashboard,
            file_path=file_path,
            failure_reason=_failure_reason(proc) if status == "FAIL" else "",
        )
        if dashboard is not None:
            dashboard.mark_finished(index=index, status=status, detail=_dashboard_detail(proc))
        if proc and proc.processed:
            coll.add_processor(processor=proc)
    if dashboard is not None:
        dashboard.refresh(force=True)
    return coll


def bulk_read_and_merge_tuflow_csv(
    paths_to_process: list[Path],
    include_data_types: list[str],
    log_queue: LogQueue,
    console_log_level: str = "INFO",
    entity_filters: Mapping[str, Collection[str]] | Collection[str] | None = None,
    *,
    include_path_columns: bool = True,
    dashboard: LiveWorkflowDashboard | None = None,
    batch_progress: FileBatchProgress | None = None,
    max_workers: int | None = None,
) -> ProcessorCollection:
    logger.info("Starting TUFLOW culvert processing")
    files: list[Path] = collect_files(
        paths_to_process=paths_to_process,
        include_data_types=include_data_types,
        suffixes_config=SuffixesConfig.get_instance(),
    )
    if not files:
        # A validated empty scan is a normal skip, not a processing failure.
        logger.info("No matching TUFLOW files found; skipping processing.")
        return ProcessorCollection()

    if dashboard is not None:
        dashboard.set_phase("Processing")
    results: ProcessorCollection = process_files_in_parallel(
        file_list=files,
        log_queue=log_queue,
        log_level=console_log_level,
        entity_filters=entity_filters,
        include_path_columns=include_path_columns,
        dashboard=dashboard,
        batch_progress=batch_progress,
        max_workers=max_workers,
    )
    # tell the queue “no more data” and wait for its feeder thread to finish
    return results
