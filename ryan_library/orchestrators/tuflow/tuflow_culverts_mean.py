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
from typing import Literal, cast

import pandas as pd
from loguru import logger
from pandas.api.types import is_numeric_dtype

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
from ...functions.pandas.median_calc import (
    finite_sorted_rows,
    middle_position,
    middle_value,
    nearest_mean_position,
)
from ...functions.tuflow.peak_comparison import PeakSelectionResult, validate_selections, write_peak_comparison

DEFAULT_DATA_TYPES: tuple[str, ...] = ("Nmx", "Cmx", "Chan", "ccA", "RLL_Qmx", "EOF")
ACCEPTED_DATA_TYPES: frozenset[str] = frozenset(DEFAULT_DATA_TYPES)
StatisticName = Literal["mean", "median", "statistic"]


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
    selection: params.Policy | None = None,
    selections: Mapping[str, params.Policy] | None = None,
    mean_representative: params.MeanRepresentative = params.MEAN.NEAREST_LOWER,
    critical_ranking: params.CriticalRanking = params.RANK.STATISTIC,
) -> bool:
    """Export arithmetic means, one custom selection, or a named comparison from one load."""
    return _run_culvert_statistic_report(
        statistic="mean",
        selection=selection,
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
    selection: params.Policy | None = None,
    median_rank: params.MedianRank = params.MIDDLE.UPPER_MIDDLE,
) -> bool:
    """Export ranked medians with the actual event selected by its discharge."""
    return _run_culvert_statistic_report(
        statistic="median",
        selection=selection,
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
                aggregated_df: pd.DataFrame = collection.combine_1d_maximums()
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
                    comparison = compare_culvert_peaks(aggregated_df, selections)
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
                            "use the finite values among those observations."
                        ),
                        raw=aggregated_df if export_raw else None,
                    )
                else:
                    aep_dur_stat: pd.DataFrame = _find_culvert_aep_dur_statistic(
                        aggregated_df=aggregated_df,
                        statistic=statistic,
                        selection=selection,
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


ADOPTED_SOURCE_COLUMNS: tuple[str, ...] = ("Q", "V", "DS_h", "US_h")
ADOPTED_CONTEXT_COLUMNS: tuple[str, ...] = ("tp_text", "internalName")
EXCLUDED_MEAN_NUMERIC_COLUMNS: frozenset[str] = frozenset({"tp_numeric"})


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
            "Identical keys preserve input order."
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


def _governing_discharge_column(statistic: StatisticName, critical_ranking: params.RANK) -> str:
    if critical_ranking == params.RANK.REPRESENTATIVE:
        return "adopted_Q"
    return f"{statistic}_Q"


def find_culvert_aep_dur_mean(
    aggregated_df: pd.DataFrame, *, mean_representative: params.MeanRepresentative = params.MEAN.NEAREST_LOWER
) -> pd.DataFrame:
    """Return mean statistics grouped by AEP, Duration, run variant and Culvert.

    Temporal patterns are intentionally collapsed here so each duration row represents
    the mean response across contributing TPs. Also determines "adopted" values: for
    each group, the representative rule selects an actual Q relative to the
    arithmetic mean Q. That run supplies Q, V, DS_h and US_h.
    """
    return _find_culvert_aep_dur_statistic(
        aggregated_df=aggregated_df, statistic="mean", mean_representative=params.MEAN(mean_representative)
    )


def find_culvert_aep_dur_median(
    aggregated_df: pd.DataFrame, *, median_rank: params.MedianRank = params.MIDDLE.UPPER_MIDDLE
) -> pd.DataFrame:
    """Return ranked medians grouped by AEP, duration, run variant and culvert.

    Temporal patterns are intentionally collapsed here so each duration row represents
    the selected middle rank across contributing TPs. The run at that rank
    of Q supplies the adopted Q, V, DS_h and US_h.
    """
    return _find_culvert_aep_dur_statistic(
        aggregated_df=aggregated_df, statistic="median", median_rank=params.MIDDLE(median_rank)
    )


def select_culvert_peaks(aggregated_df: pd.DataFrame, selection: params.Policy) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return per-duration and critical peaks for the same independent choices."""
    bins = _find_culvert_aep_dur_statistic(aggregated_df, "statistic", selection=selection)
    return bins, _find_culvert_aep_statistic_max(bins, "statistic", critical_ranking=selection.critical_ranking)


def compare_culvert_peaks(
    aggregated_df: pd.DataFrame,
    selections: Mapping[str, params.Policy],
) -> dict[str, PeakSelectionResult]:
    """Run named selections against one loaded culvert maximums table in the supplied order."""
    validate_selections(selections)
    results: dict[str, PeakSelectionResult] = {}
    for name, selection in selections.items():
        durations, critical = select_culvert_peaks(aggregated_df, selection)
        results[name] = PeakSelectionResult(selection, durations, critical)
    return results


def _find_culvert_aep_dur_statistic(
    aggregated_df: pd.DataFrame,
    statistic: StatisticName,
    *,
    selection: params.Policy | None = None,
    mean_representative: params.MEAN = params.MEAN.NEAREST_LOWER,
    median_rank: params.MIDDLE = params.MIDDLE.UPPER_MIDDLE,
) -> pd.DataFrame:
    """Return grouped culvert statistics for each AEP/Duration/run/Culvert group."""
    if aggregated_df.empty:
        return pd.DataFrame()

    group_columns: list[str] = _group_columns(df=aggregated_df, include_duration=True)
    if not group_columns:
        logger.error("Required grouping columns were not found in the aggregated culvert DataFrame.")
        return pd.DataFrame()

    if "Q" not in aggregated_df.columns:
        logger.warning("Discharge Q is required for culvert TP statistics; refusing geometry-only report.")
        return pd.DataFrame()

    q_values = pd.to_numeric(arg=aggregated_df["Q"], errors="coerce")
    finite_q = q_values.notna() & q_values.abs().ne(float("inf"))
    valid_df = aggregated_df.loc[finite_q].copy()
    valid_df["Q"] = q_values.loc[finite_q]

    numeric_columns: list[str] = [
        col
        for col in valid_df.columns
        if col not in EXCLUDED_MEAN_NUMERIC_COLUMNS and is_numeric_dtype(arr_or_dtype=valid_df[col])
    ]
    if not numeric_columns:
        logger.warning(f"No numeric columns available for culvert {statistic} calculations.")
        return pd.DataFrame()

    # Keep only finite field values, and base the group population on finite Q.
    # Other independent fields may still be unavailable for an otherwise valid TP.
    for column in numeric_columns:
        values = pd.to_numeric(arg=valid_df[column], errors="coerce")
        valid_df[column] = values.where(values.abs().ne(float("inf")))

    grouped = valid_df.groupby(group_columns, observed=True)

    # Calculate statistic values for all numeric columns.
    if statistic == "mean":
        statistic_df: pd.DataFrame = grouped[numeric_columns].mean(numeric_only=True).reset_index()
    else:
        statistic_rows: list[dict[str, object]] = []
        for key, group in grouped:
            statistic_entry: dict[str, object] = _group_key_values(group_columns=group_columns, key=key)
            for column in numeric_columns:
                if selection is None:
                    statistic_entry[column] = middle_value(group=group, value_column=column, median_rank=median_rank)
                else:
                    values = group[column].dropna().tolist()
                    statistic_entry[column] = selection.summarise(values).value if values else pd.NA
            statistic_rows.append(statistic_entry)
        statistic_df = pd.DataFrame(data=statistic_rows)
    rename_map: dict[str, str] = {column: f"{statistic}_{column}" for column in numeric_columns}
    statistic_df = statistic_df.rename(columns=rename_map)

    observed = aggregated_df.groupby(group_columns, observed=True).size().rename("count_total").reset_index()
    contributing = grouped.size().rename("count").reset_index()
    count_df: pd.DataFrame = observed.merge(right=contributing, on=group_columns, how="left")
    count_df["count"] = count_df["count"].fillna(0).astype("Int64")
    count_df["count_total"] = count_df["count_total"].astype("Int64")
    count_df["count_unusable"] = count_df["count_total"] - count_df["count"]
    count_df["tp_population_status"] = "OK"
    count_df.loc[count_df["count_unusable"] > 0, "tp_population_status"] = "PARTIAL"
    count_df.loc[count_df["count"] == 0, "tp_population_status"] = "UNUSABLE"
    if bool((~finite_q).any()):
        logger.warning(
            "Excluded {} missing/nonfinite Q observations from culvert {} statistics.",
            int((~finite_q).sum()),
            statistic,
        )

    # Determine min/max values for key columns
    range_columns: list[str] = [column for column in ADOPTED_SOURCE_COLUMNS if column in aggregated_df.columns]
    min_df: pd.DataFrame = pd.DataFrame()
    max_df: pd.DataFrame = pd.DataFrame()
    if range_columns:
        min_df = grouped[range_columns].min(numeric_only=True).reset_index()
        min_df = min_df.rename(columns={column: f"min_{column}" for column in range_columns})

        max_df = grouped[range_columns].max(numeric_only=True).reset_index()
        max_df = max_df.rename(columns={column: f"max_{column}" for column in range_columns})

    # Use one actual run for all adopted values.
    adopted_rows: list[dict[str, object]] = []
    if range_columns:
        for key, raw_group in grouped:
            group: pd.DataFrame = raw_group
            adopted_entry: dict[str, object] = _group_key_values(
                group_columns=group_columns,
                key=cast("object", key),
            )

            q_series: pd.Series | None = pd.to_numeric(group["Q"], errors="coerce") if "Q" in group.columns else None
            closest_row: pd.Series | None = None
            if q_series is not None and bool(q_series.notna().any()):
                ordered = finite_sorted_rows(group=group, value_column="Q")
                position: int | None
                if selection is not None:
                    position = selection.summarise(ordered["Q"].tolist()).index
                elif statistic == "mean":
                    position = nearest_mean_position(ordered["Q"], mean_representative=mean_representative)
                else:
                    position = middle_position(len(ordered), median_rank)
                if position is not None:
                    closest_row = ordered.iloc[position]

            if closest_row is not None:
                for column in range_columns:
                    adopted_entry[f"adopted_{column}"] = closest_row.get(column, pd.NA)
                for column in ADOPTED_CONTEXT_COLUMNS:
                    if column in group.columns:
                        adopted_entry[f"adopted_{column}"] = closest_row.get(column, pd.NA)
            else:
                for column in range_columns:
                    adopted_entry[f"adopted_{column}"] = pd.NA
                for column in ADOPTED_CONTEXT_COLUMNS:
                    if column in group.columns:
                        adopted_entry[f"adopted_{column}"] = pd.NA

            adopted_rows.append(adopted_entry)

    adopted_df: pd.DataFrame = pd.DataFrame(data=adopted_rows) if adopted_rows else pd.DataFrame()

    # Merge everything together
    merged: pd.DataFrame = count_df.copy()
    for frame in (statistic_df, adopted_df, min_df, max_df):
        if not frame.empty:
            merged = merged.merge(right=frame, on=group_columns, how="left")

    if selection is not None:
        for field in ("statistic_Q", "adopted_Q"):
            if field not in merged:
                merged[field] = pd.NA
        merged["ranking_value"] = merged[_governing_discharge_column(statistic, selection.critical_ranking)]
    merged = merged.sort_values(by=group_columns, ignore_index=True)

    ordered_columns: list[str] = _ordered_columns(
        df=merged,
        lead=group_columns,
        secondary=["count", "count_total", "count_unusable", "tp_population_status"],
        value_prefixes=(f"{statistic}_", "adopted_", "min_", "max_"),
    )
    return merged.loc[:, ordered_columns]


def find_culvert_aep_mean_max(
    aep_dur_mean: pd.DataFrame, *, critical_ranking: params.CriticalRanking = params.RANK.STATISTIC
) -> pd.DataFrame:
    """Return the duration row with the highest calculated or adopted Q in each group."""
    return _find_culvert_aep_statistic_max(
        aep_dur_stat=aep_dur_mean, statistic="mean", critical_ranking=params.RANK(critical_ranking)
    )


def find_culvert_aep_median_max(aep_dur_median: pd.DataFrame) -> pd.DataFrame:
    """Return the duration row containing the highest median discharge for each AEP/culvert group.

    This finds the "Critical Duration" based on the median-across-TP results calculated previously.
    """
    return _find_culvert_aep_statistic_max(aep_dur_stat=aep_dur_median, statistic="median")


def _find_culvert_aep_statistic_max(
    aep_dur_stat: pd.DataFrame,
    statistic: StatisticName,
    *,
    critical_ranking: params.RANK = params.RANK.STATISTIC,
) -> pd.DataFrame:
    """Return the duration row containing the highest statistic for each AEP/culvert group."""
    if aep_dur_stat.empty:
        return pd.DataFrame()

    # Discharge-based reports must not promote geometry or metadata to the
    # governing hydraulic statistic when Q is absent.
    if _preferred_metric_column(aep_dur_stat=aep_dur_stat, statistic=statistic) != f"{statistic}_Q":
        logger.warning("No discharge Q statistic found for culvert {}-max calculation.", statistic)
        return pd.DataFrame()

    metric_column = _governing_discharge_column(statistic, critical_ranking)
    if metric_column not in aep_dur_stat.columns:
        logger.warning("No {} column found for culvert critical-duration ranking.", metric_column)
        return pd.DataFrame()

    # Group by AEP/Culvert (exclude duration) to find the max across durations.
    group_columns: list[str] = _group_columns(df=aep_dur_stat, include_duration=False)
    if not group_columns:
        logger.error(f"Required grouping columns were not found for the culvert {statistic}-max calculation.")
        return pd.DataFrame()

    df: pd.DataFrame = aep_dur_stat.copy()
    metric_work_column: str = f"_{statistic}_metric"
    has_metric_column: str = f"_has_{statistic}_metric"
    bin_column: str = f"{statistic}_bin"
    df[metric_work_column] = pd.to_numeric(df[metric_column], errors="coerce")
    df[has_metric_column] = df[metric_work_column].notna() & df[metric_work_column].abs().ne(float("inf"))

    if not df[has_metric_column].any():
        logger.warning(f"{statistic.title()} metric column '{metric_column}' does not contain any numeric values.")
        return pd.DataFrame()

    # Count how many valid entries exist for this group.
    df[bin_column] = df.groupby(group_columns, observed=True)[has_metric_column].transform("sum").astype("Int64")

    # Find the index of the max value within each group.
    idx = df[df[has_metric_column]].groupby(by=group_columns, observed=True)[metric_work_column].idxmax()
    result: pd.DataFrame = df.loc[idx].drop(columns=[metric_work_column, has_metric_column]).reset_index(drop=True)
    result = result.sort_values(group_columns, ignore_index=True)

    ordered_columns: list[str] = _ordered_columns(
        df=result,
        lead=_group_columns(df=result, include_duration=True),
        secondary=["count", bin_column],
        value_prefixes=(f"{statistic}_", "adopted_", "min_", "max_"),
    )
    return result.loc[:, ordered_columns]


def _group_key_values(group_columns: list[str], key: object) -> dict[str, object]:
    """Return grouping column values for a pandas groupby key."""
    if isinstance(key, tuple):
        key_values: tuple[object, ...] = cast("tuple[object, ...]", key)
        return dict(zip(group_columns, key_values, strict=False))
    return {group_columns[0]: key}


def _preferred_metric_column(aep_dur_stat: pd.DataFrame, statistic: StatisticName) -> str | None:
    """Return the preferred statistic column used to identify maximum durations (e.g. mean_Q)."""
    prefix: str = f"{statistic}_"
    candidate_columns: list[str] = [column for column in aep_dur_stat.columns if column.startswith(prefix)]
    if not candidate_columns:
        return None

    preferred_order: tuple[str, ...] = (
        f"{prefix}Q",
        f"{prefix}V",
        f"{prefix}DS_h",
        f"{prefix}US_h",
    )
    for preferred in preferred_order:
        if preferred in candidate_columns:
            return preferred
    return candidate_columns[0]


def _group_columns(df: pd.DataFrame, include_duration: bool) -> list[str]:
    """Return the ordered list of grouping columns present in ``df``."""
    base_order: list[str] = ["aep_text"]
    if include_duration:
        base_order.append("duration_text")
    base_order.append("trim_runcode")
    base_order.append("Chan ID")

    resolved: list[str] = [column for column in base_order if column in df.columns]
    if "Chan ID" not in resolved:
        return []
    return resolved


def _ordered_columns(
    df: pd.DataFrame,
    lead: list[str],
    secondary: list[str],
    value_prefixes: Sequence[str],
) -> list[str]:
    """Return an ordered list of columns for presentation."""
    ordered: list[str] = []
    for column in lead + secondary:
        if column in df.columns and column not in ordered:
            ordered.append(column)

    for prefix in value_prefixes:
        prefixed_columns: list[str] = sorted([column for column in df.columns if column.startswith(prefix)])
        ordered.extend([column for column in prefixed_columns if column not in ordered])

    for column in df.columns:
        if column not in ordered:
            ordered.append(column)

    return ordered
