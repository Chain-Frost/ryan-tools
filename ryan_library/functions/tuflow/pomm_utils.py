"""Discover and combine POMM inputs and retain the established peak-report API."""

# pyright: reportUnknownMemberType=false, reportUnknownArgumentType=false, reportUnknownVariableType=false
from __future__ import annotations

__lazy_modules__: list[str] = ["pandas"]

from collections.abc import Collection
from pathlib import Path
from typing import TYPE_CHECKING

import pandas as pd
from loguru import logger
from pandas import DataFrame

from ryan_library.classes.suffixes_and_dtypes import SuffixesConfig
from ryan_library.functions.loguru_helpers import setup_logger
from ryan_library.functions.tuflow.tuflow_common import FileBatchProgress, collect_files, process_files_in_parallel
from ryan_library.processors.tuflow.base_processor import BaseProcessor
from ryan_library.processors.tuflow.processor_collection import ProcessorCollection

from .pomm_report import (
    save_peak_report,
    save_peak_report_mean,
    save_peak_report_median,
    save_to_excel,
)
from .pomm_statistics import (
    STANDARD_DURATIONS_MINUTES,
    compare_pomm_peaks,
    find_aep_dur_max,
    find_aep_dur_mean,
    find_aep_dur_median,
    find_aep_max,
    find_aep_mean_max,
    find_aep_median_max,
    select_pomm_peaks,
    selection_rows,
)

if TYPE_CHECKING:
    from ryan_library.functions.live_dashboard import LiveWorkflowDashboard
    from ryan_library.functions.loguru_helpers import LogQueue


__all__ = [
    "STANDARD_DURATIONS_MINUTES",
    "aggregated_from_paths",
    "combine_df_from_paths",
    "combine_processors_from_paths",
    "compare_pomm_peaks",
    "find_aep_dur_max",
    "find_aep_dur_mean",
    "find_aep_dur_median",
    "find_aep_max",
    "find_aep_mean_max",
    "find_aep_median_max",
    "save_peak_report",
    "save_peak_report_mean",
    "save_peak_report_median",
    "save_to_excel",
    "select_pomm_peaks",
    "selection_rows",
]


def combine_processors_from_paths(
    paths_to_process: list[Path],
    include_data_types: Collection[str] | None = None,
    console_log_level: str = "INFO",
    locations_to_include: Collection[str] | None = None,
    log_queue: LogQueue | None = None,
    *,
    batch_progress: FileBatchProgress | None = None,
    dashboard: LiveWorkflowDashboard | None = None,
) -> ProcessorCollection:
    """Return a :class:`ProcessorCollection` for the provided directories."""
    if include_data_types is None:
        include_data_types = ["POMM"]

    normalized_locations: frozenset[str] = BaseProcessor.normalize_locations(locations_to_include)

    def _run_with_queue(queue: LogQueue) -> ProcessorCollection:
        logger.info(
            "Starting POMM processing for combine_processors_from_paths. Data types: {}; searching in {} folder(s).",
            include_data_types,
            len(paths_to_process),
        )
        csv_file_list: list[Path] = collect_files(
            paths_to_process=paths_to_process,
            include_data_types=include_data_types,
            suffixes_config=SuffixesConfig.get_instance(),
        )
        if not csv_file_list:
            if batch_progress is not None:
                batch_progress.reset(scheduled=0)
            logger.info("No valid files found to process.")
            return ProcessorCollection()
        logger.info("Found {} CSV file(s) to process.", len(csv_file_list))

        if normalized_locations:
            logger.info("Applying location filter during processing for {} location(s).", len(normalized_locations))

        if dashboard is not None:
            dashboard.set_phase("Processing")
        results_set_local: ProcessorCollection = process_files_in_parallel(
            file_list=csv_file_list,
            log_queue=queue,
            log_level=console_log_level,
            entity_filters=normalized_locations or None,
            batch_progress=batch_progress,
            dashboard=dashboard,
        )
        processed_count: int = len(results_set_local.processors)
        combined_rows: int = sum(len(processor.df) for processor in results_set_local.processors)
        logger.info("Processed {} file(s); combined {} row(s) before filters.", processed_count, combined_rows)
        return results_set_local

    if log_queue is None:
        with setup_logger(console_log_level=console_log_level) as new_queue:
            results_set: ProcessorCollection = _run_with_queue(queue=new_queue)
    else:
        results_set = _run_with_queue(log_queue)

    return results_set


def combine_df_from_paths(
    paths_to_process: list[Path],
    include_data_types: Collection[str] | None = None,
    console_log_level: str = "INFO",
    locations_to_include: Collection[str] | None = None,
    log_queue: LogQueue | None = None,
    *,
    batch_progress: FileBatchProgress | None = None,
    dashboard: LiveWorkflowDashboard | None = None,
) -> DataFrame:
    """Return an aggregated DataFrame for the given directories."""
    results_set: ProcessorCollection = combine_processors_from_paths(
        paths_to_process=paths_to_process,
        include_data_types=include_data_types,
        console_log_level=console_log_level,
        locations_to_include=locations_to_include,
        log_queue=log_queue,
        batch_progress=batch_progress,
        dashboard=dashboard,
    )

    if not results_set.processors:
        return DataFrame()

    if dashboard is not None:
        dashboard.set_phase("Aggregating")
    # The requested input types have already been selected by collect_files().
    # pomm_combine() drops RLL_Qmx because its registered dataformat is Maximums.
    combined: DataFrame = results_set.combine_raw()
    logger.info("Combined POMM/RLL data into a single DataFrame with {} row(s).", len(combined))
    return combined


def aggregated_from_paths(
    paths: list[Path],
    locations_to_include: frozenset[str] | None = None,
    include_data_types: Collection[str] | None = None,
    log_queue: LogQueue | None = None,
    *,
    batch_progress: FileBatchProgress | None = None,
    dashboard: LiveWorkflowDashboard | None = None,
) -> DataFrame:
    """Process directories and return a combined POMM DataFrame."""
    df: DataFrame = combine_df_from_paths(
        paths_to_process=paths,
        locations_to_include=locations_to_include,
        include_data_types=include_data_types,
        log_queue=log_queue,
        batch_progress=batch_progress,
        dashboard=dashboard,
    )

    if df.empty:
        return df
    logger.info("Aggregated dataframe ready for normalisation with {} row(s).", len(df))

    # RLL_Qmx is a signed *maximum* flow result (Qmax), whereas POMM
    # AbsMax is the larger magnitude of its time-series minimum and maximum.
    # Preserve the original signed Q and the source filename for provenance.
    # No missing RLL time-series minimum can be reconstructed from Qmax.
    if "Chan ID" in df.columns:
        channel_ids = df["Chan ID"].astype("string")
        if "Location" in df.columns:
            # A mixed POMM/RLL collection may have categorical Location values
            # whose categories do not contain the incoming RLL identifiers.
            df["Location"] = df["Location"].astype("string").fillna(value=channel_ids)
        else:
            df["Location"] = channel_ids

    if "Q" in df.columns:
        signed_q = pd.to_numeric(arg=df["Q"], errors="coerce")
        magnitude_q = signed_q.abs()
        if "AbsMax" in df.columns:
            df["AbsMax"] = pd.to_numeric(arg=df["AbsMax"], errors="coerce").fillna(value=magnitude_q)
        else:
            df["AbsMax"] = magnitude_q
        if "SignedAbsMax" in df.columns:
            df["SignedAbsMax"] = df["SignedAbsMax"].fillna(value=signed_q)
        else:
            df["SignedAbsMax"] = signed_q

    if "Type" not in df.columns:
        df["Type"] = "Q"
    else:
        # Keep RLL's Q distinct from POMM's Flow: each is independently
        # grouped, despite both describing discharge.
        df["Type"] = df["Type"].astype("string").fillna(value="Q")

    return df
