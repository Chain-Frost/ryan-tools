# ryan_library/orchestrators/tuflow/tuflow_culverts_mean.py
"""Generate AEP/Duration Mean and Median Summaries for Culvert Results.

This module groups culvert results by AEP and duration and calculates arithmetic
means or ranked medians. It adopts related values from a real simulation and
identifies the critical duration using the chosen discharge metric.
"""

from __future__ import annotations

__lazy_modules__ = ["pandas"]

from collections.abc import Collection, Mapping, Sequence
from datetime import datetime
from pathlib import Path

import pandas as pd
from loguru import logger

from ryan_library.functions.excel_export import ExcelExporter
from ryan_library.functions.live_dashboard import LiveWorkflowDashboard, WorkflowMetric
from ryan_library.functions.loguru_helpers import setup_logger
from ryan_library.functions.tuflow.tuflow_common import FileBatchProgress, bulk_read_and_merge_tuflow_csv
from ryan_library.functions.tuflow.wrapper_helpers import (
    normalize_data_types,
    validate_discovery_settings,
    warn_on_invalid_types,
)
from ryan_library.processors.tuflow.processor_collection import ProcessorCollection

from ...functions import ensemble_settings as params
from ...functions.tuflow.culvert_peaks import (
    ADOPTED_CONTEXT_COLUMNS,
    ADOPTED_SOURCE_COLUMNS,
    EXCLUDED_MEAN_NUMERIC_COLUMNS,
    StatisticName,
    compare_culvert_peaks,
    find_culvert_aep_dur_mean,
    find_culvert_aep_dur_median,
    find_culvert_aep_mean_max,
    find_culvert_aep_median_max,
    select_culvert_peaks,
)
from ...functions.tuflow.culvert_peaks import find_culvert_aep_dur_statistic as _find_culvert_aep_dur_statistic
from ...functions.tuflow.culvert_peaks import find_culvert_aep_statistic_max as _find_culvert_aep_statistic_max
from ...functions.tuflow.culvert_peaks import governing_discharge_column as _governing_discharge_column
from ...functions.tuflow.peak_comparison import peak_workbook_options, validate_selections, write_peak_comparison

__all__ = [
    "ACCEPTED_DATA_TYPES",
    "ADOPTED_CONTEXT_COLUMNS",
    "ADOPTED_SOURCE_COLUMNS",
    "DEFAULT_DATA_TYPES",
    "EXCLUDED_MEAN_NUMERIC_COLUMNS",
    "StatisticName",
    "compare_culvert_peaks",
    "find_culvert_aep_dur_mean",
    "find_culvert_aep_dur_median",
    "find_culvert_aep_mean_max",
    "find_culvert_aep_median_max",
    "run_culvert_mean_report",
    "run_culvert_median_report",
    "select_culvert_peaks",
]

DEFAULT_DATA_TYPES: tuple[str, ...] = ("Nmx", "Cmx", "Chan", "ccA", "RLL_Qmx", "EOF")
ACCEPTED_DATA_TYPES: frozenset[str] = frozenset(DEFAULT_DATA_TYPES)


def run_culvert_mean_report(
    script_directory: Path | None = None,
    paths_to_process: Sequence[Path] | None = None,
    log_level: str | None = None,
    include_data_types: Sequence[str] | None = None,
    locations_to_include: Collection[str] | None = None,
    export_raw: bool = True,
    *,
    use_live_dashboard: bool = True,
    live_refresh_per_second: float = 2.0,
    live_max_rows: int = 10,
    log_file: str | None = None,
    file_log_level: str = "INFO",
    expected_tps: Sequence[str] | None = None,
    selection: params.Policy | None = None,
    selections: Mapping[str, params.Policy] | None = None,
    mean_representative: params.MeanRepresentative = params.MEAN.NEAREST_LOWER,
    critical_ranking: params.CriticalRanking = params.RANK.STATISTIC,
) -> bool:
    """Export arithmetic means, one custom selection, or a named comparison from one load."""
    return _run_culvert_statistic_report(
        statistic="mean",
        selection=selection,
        expected_tps=expected_tps,
        selections=selections,
        output_suffix="mean",
        script_directory=script_directory,
        paths_to_process=paths_to_process,
        log_level=log_level,
        include_data_types=include_data_types,
        locations_to_include=locations_to_include,
        export_raw=export_raw,
        use_live_dashboard=use_live_dashboard,
        live_refresh_per_second=live_refresh_per_second,
        live_max_rows=live_max_rows,
        log_file=log_file,
        file_log_level=file_log_level,
        mean_representative=params.MEAN(mean_representative),
        critical_ranking=params.RANK(critical_ranking),
    )


def run_culvert_median_report(
    script_directory: Path | None = None,
    paths_to_process: Sequence[Path] | None = None,
    log_level: str | None = None,
    include_data_types: Sequence[str] | None = None,
    locations_to_include: Collection[str] | None = None,
    export_raw: bool = True,
    *,
    use_live_dashboard: bool = True,
    live_refresh_per_second: float = 2.0,
    live_max_rows: int = 10,
    log_file: str | None = None,
    file_log_level: str = "INFO",
    expected_tps: Sequence[str] | None = None,
    selection: params.Policy | None = None,
    median_rank: params.MedianRank = params.MIDDLE.UPPER_MIDDLE,
) -> bool:
    """Export ranked medians with the actual event selected by its discharge."""
    return _run_culvert_statistic_report(
        statistic="median",
        selection=selection,
        expected_tps=expected_tps,
        output_suffix="med",
        script_directory=script_directory,
        paths_to_process=paths_to_process,
        log_level=log_level,
        include_data_types=include_data_types,
        locations_to_include=locations_to_include,
        export_raw=export_raw,
        use_live_dashboard=use_live_dashboard,
        live_refresh_per_second=live_refresh_per_second,
        live_max_rows=live_max_rows,
        log_file=log_file,
        file_log_level=file_log_level,
        median_rank=params.MIDDLE(median_rank),
    )


def _run_culvert_statistic_report(
    *,
    statistic: StatisticName,
    output_suffix: str,
    script_directory: Path | None = None,
    paths_to_process: Sequence[Path] | None = None,
    log_level: str | None = None,
    include_data_types: Sequence[str] | None = None,
    locations_to_include: Collection[str] | None = None,
    export_raw: bool = True,
    use_live_dashboard: bool = True,
    live_refresh_per_second: float = 2.0,
    live_max_rows: int = 10,
    log_file: str | None = None,
    file_log_level: str = "INFO",
    expected_tps: Sequence[str] | None = None,
    selection: params.Policy | None = None,
    selections: Mapping[str, params.Policy] | None = None,
    mean_representative: params.MEAN = params.MEAN.NEAREST_LOWER,
    critical_ranking: params.RANK = params.RANK.STATISTIC,
    median_rank: params.MIDDLE = params.MIDDLE.UPPER_MIDDLE,
) -> bool:
    """Compute existing peak statistics while reporting the full export lifecycle."""
    if script_directory is None:
        script_directory = Path.cwd()
    effective_paths_to_process: list[Path] = list((script_directory,) if paths_to_process is None else paths_to_process)
    if selections is not None:
        if selection is not None:
            msg = "Supply selection or selections."
            raise ValueError(msg)
        validate_selections(selections)
        output_suffix = "comparison"
    if selection is not None:
        statistic = "statistic"
        output_suffix = "selection"
        critical_ranking = selection.critical_ranking
        logger.info("Culvert selection {}", selection.describe())
    context: str = f"Culvert {output_suffix if selections is not None else statistic} report"

    data_types, invalid_types = normalize_data_types(
        requested=include_data_types,
        default=DEFAULT_DATA_TYPES,
        accepted=ACCEPTED_DATA_TYPES,
    )
    validate_discovery_settings(
        paths_to_process=effective_paths_to_process,
        selected_data_types=data_types,
        accepted_data_types=ACCEPTED_DATA_TYPES,
        context=context,
    )
    dashboard = LiveWorkflowDashboard(
        title=context,
        enabled=use_live_dashboard,
        refresh_per_second=live_refresh_per_second,
        max_rows=live_max_rows,
    )
    progress = FileBatchProgress()
    console_level = log_level if log_level is not None else ("SUCCESS" if use_live_dashboard else "INFO")

    with setup_logger(
        console_log_level=console_level,
        log_file=log_file,
        file_log_level=file_log_level,
    ) as log_queue:
        with dashboard:
            try:
                dashboard.set_phase("Discovering")
                warn_on_invalid_types(
                    invalid_types=invalid_types,
                    accepted_types=ACCEPTED_DATA_TYPES,
                    context=context,
                )
                collection: ProcessorCollection = bulk_read_and_merge_tuflow_csv(
                    paths_to_process=effective_paths_to_process,
                    include_data_types=data_types,
                    log_queue=log_queue,
                    console_log_level=console_level,
                    dashboard=dashboard if use_live_dashboard else None,
                    batch_progress=progress,
                )
                # Preserve existing collection-level filtering and the warning for
                # nonempty but whitespace-only selections.
                if locations_to_include:
                    normalized_locations: frozenset[str] = collection.filter_locations(locations=locations_to_include)
                    if not normalized_locations:
                        logger.warning(
                            "Location filter provided but no valid values found. Continuing without filtering."
                        )

                if not collection.processors:
                    warn_on_invalid_types(
                        invalid_types=invalid_types,
                        accepted_types=ACCEPTED_DATA_TYPES,
                        context=f"{context} completed",
                    )
                    logger.warning("No culvert result files were processed. Skipping export.")
                    dashboard.finish(outcome="FAILED" if progress.failed else "SKIPPED", detail="no inputs to export")
                    return progress.failed == 0

                dashboard.set_phase("Aggregating")
                aggregated_df: pd.DataFrame = collection.combine_1d_maximums(keep_discharge_source=True)
                if aggregated_df.empty:
                    warn_on_invalid_types(
                        invalid_types=invalid_types,
                        accepted_types=ACCEPTED_DATA_TYPES,
                        context=f"{context} completed",
                    )
                    logger.warning("Combined culvert maximums DataFrame is empty. Skipping export.")
                    dashboard.finish(outcome="FAILED" if progress.failed else "SKIPPED", detail="empty maximums")
                    return progress.failed == 0

                if selections is not None:
                    comparison = compare_culvert_peaks(aggregated_df, selections, expected_tps=expected_tps)
                    timestamp = datetime.now().strftime("%Y%m%d-%H%M")
                    output_name = f"{timestamp}_culvert_comparison_peaks.xlsx"
                    dashboard.set_metrics(
                        [
                            WorkflowMetric("AEP-duration rows", sum(len(r.durations) for r in comparison.values())),
                            WorkflowMetric("Critical rows", sum(len(r.critical) for r in comparison.values())),
                        ]
                    )
                    if all(result.durations.empty for result in comparison.values()):
                        dashboard.finish(
                            outcome="FAILED" if progress.failed else "SKIPPED", detail="no statistic groups"
                        )
                        return progress.failed == 0
                    dashboard.set_phase("Exporting")
                    write_peak_comparison(
                        script_directory / output_name,
                        comparison,
                        population=(
                            "Only observations with finite Q contribute. Zero is valid. For each other numeric field, "
                            "use the finite values among those observations. The adopted discharge source identifies "
                            "the file supplying the selected run's Q maximum. Other maxima may come from different files."
                        ),
                        raw=aggregated_df if export_raw else None,
                    )
                else:
                    aep_dur_stat: pd.DataFrame = _find_culvert_aep_dur_statistic(
                        aggregated_df=aggregated_df,
                        statistic=statistic,
                        selection=selection,
                        expected_tps=expected_tps,
                        mean_representative=mean_representative,
                        median_rank=median_rank,
                    )
                    dashboard.set_metrics(
                        [
                            WorkflowMetric("AEP-duration groups", len(aep_dur_stat), unit="groups"),
                            WorkflowMetric(
                                "Files finished", progress.completed, total=progress.scheduled, unit="files"
                            ),
                        ]
                    )
                    if aep_dur_stat.empty:
                        warn_on_invalid_types(
                            invalid_types=invalid_types,
                            accepted_types=ACCEPTED_DATA_TYPES,
                            context=f"{context} completed",
                        )
                        logger.warning("Unable to calculate AEP/Duration {} statistics. Skipping export.", statistic)
                        dashboard.finish(
                            outcome="FAILED" if progress.failed else "SKIPPED", detail="no statistic groups"
                        )
                        return progress.failed == 0

                    aep_stat_max: pd.DataFrame = _find_culvert_aep_statistic_max(
                        aep_dur_stat=aep_dur_stat,
                        statistic=statistic,
                        critical_ranking=critical_ranking,
                    )
                    dashboard.set_metrics(
                        [
                            WorkflowMetric("AEP-duration groups", len(aep_dur_stat), unit="groups"),
                            WorkflowMetric("Critical groups", len(aep_stat_max), unit="groups"),
                        ]
                    )

                    timestamp: str = datetime.now().strftime("%Y%m%d-%H%M")
                    output_name: str = f"{timestamp}_culvert_{output_suffix}_peaks.xlsx"
                    sheet_names: list[str] = [f"aep-dur-{output_suffix}", f"aep-{output_suffix}-max"]
                    sheet_frames: list[pd.DataFrame] = [aep_dur_stat, aep_stat_max]
                    if export_raw:
                        sheet_names.append("culvert-maximums")
                        sheet_frames.append(aggregated_df)

                    dashboard.set_phase("Exporting")
                    ExcelExporter().export_dataframes(
                        export_dict={
                            Path(output_name).stem: {
                                "dataframes": sheet_frames,
                                "sheets": sheet_names,
                            }
                        },
                        output_directory=script_directory,
                        file_name=output_name,
                        include_data_dictionary=True,
                        workbook_options=peak_workbook_options(
                            {sheet_names[0]: aep_dur_stat, sheet_names[1]: aep_stat_max}, allow_oversize_fallback=True
                        ),
                        data_dictionary_metadata=_report_metadata(
                            statistic,
                            selection=selection,
                            mean_representative=mean_representative,
                            critical_ranking=critical_ranking,
                            median_rank=median_rank,
                        ),
                    )
                logger.info("{} exported to {}", context, script_directory / output_name)
                warn_on_invalid_types(
                    invalid_types=invalid_types,
                    accepted_types=ACCEPTED_DATA_TYPES,
                    context=f"{context} completed",
                )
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
                logger.exception("Culvert {} report failed during processing or export.", statistic)
                dashboard.finish(outcome="FAILED", detail="processing or export failed")
                raise


def _report_metadata(
    statistic: StatisticName,
    *,
    mean_representative: params.MEAN,
    critical_ranking: params.RANK,
    median_rank: params.MIDDLE,
    selection: params.Policy | None = None,
) -> dict[str, str]:
    """Describe the reported statistic, adopted run and governing duration."""
    median_label = "lower-middle" if median_rank == params.MIDDLE.LOWER_MIDDLE else "upper-middle"
    governing_column = _governing_discharge_column(statistic, critical_ranking)
    metadata = {
        "Workflow": f"Culvert {statistic} peak report",
        "Population": (
            "Only observations with finite Q contribute. Zero is valid. For each other numeric field, "
            "use the finite values among those observations."
        ),
        "Duration statistic": (
            "Calculate a separate arithmetic mean for each numeric result field."
            if statistic == "mean"
            else f"Select the {median_label} value of each numeric result field separately."
        ),
        "Representative event": (
            f"The adopted values come from the TP selected by {mean_representative.value}. "
            + _mean_representative_description(mean_representative)
            if statistic == "mean"
            else f"The adopted values come from the TP with {median_label} Q."
        ),
        "Representative value ties": (
            "Equal Q values are ordered by TP number, TP label, run name and file where available. "
            "Source paths break remaining ties. Identical keys preserve input order."
        ),
        "Discharge source": (
            "The adopted discharge file and path identify the source of the selected run's Q maximum. "
            "The full path breaks ties between files giving that maximum. Other maxima may come from different files."
        ),
        "Critical duration ranking": (
            f"Maximum {governing_column} across durations. Equal maxima keep the first duration summary row."
        ),
    }

    if selection is not None:
        metadata.update(
            {
                "Workflow": "Culvert peak selection",
                "Duration statistic": f"{selection.statistic} for each numeric result field separately (statistic_*).",
                "Representative event": f"{selection.representative} applied to Q. All adopted fields refer to that event. None leaves them blank.",
                "Selection": selection.describe(),
            }
        )
    return metadata


def _mean_representative_description(method: params.MEAN) -> str:
    """Explain which observed discharge can supply the adopted values."""
    return {
        params.MEAN.NEAREST_LOWER: "Use Q nearest the arithmetic mean Q. Equal distances select the lower Q.",
        params.MEAN.NEAREST_UPPER: "Use Q nearest the arithmetic mean Q. Equal distances select the higher Q.",
        params.MEAN.AT_OR_BELOW: "Use the highest observed Q at or below the arithmetic mean Q.",
        params.MEAN.AT_OR_ABOVE: "Use the lowest observed Q at or above the arithmetic mean Q.",
    }[method]
