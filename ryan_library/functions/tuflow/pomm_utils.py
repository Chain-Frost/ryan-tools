# ryan_library/functions/tuflow/pomm_utils.py
"""Utility helpers for processing POMM CSV files."""

# pyright: reportUnknownMemberType=false, reportUnknownArgumentType=false, reportUnknownVariableType=false
from __future__ import annotations

__lazy_modules__: list[str] = ["pandas"]

from collections.abc import Callable, Collection, Mapping, Sequence
from datetime import UTC, datetime
from math import isfinite
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast

import pandas as pd
from loguru import logger
from pandas import DataFrame, Series

from ryan_library.classes.column_definitions import ColumnMetadataRegistry
from ryan_library.classes.suffixes_and_dtypes import SuffixesConfig
from ryan_library.classes.tuflow_string_classes import TuflowStringParser
from ryan_library.functions.excel_export import (
    DATA_DICTIONARY_SHEET_NAME,
    ExcelExporter,
    build_data_dictionary,
)
from ryan_library.functions.loguru_helpers import setup_logger
from ryan_library.functions.tuflow.tuflow_common import FileBatchProgress, collect_files, process_files_in_parallel
from ryan_library.functions.versioning import get_tools_version
from ryan_library.processors.tuflow.base_processor import BaseProcessor
from ryan_library.processors.tuflow.processor_collection import ProcessorCollection

from .. import ensemble_settings as params
from ..pandas.median_calc import (
    finite_sorted_rows,
    middle_position,
    nearest_mean_position,
    summarise_duration_statistics,
)
from .peak_comparison import PeakSelectionResult, validate_selections, write_peak_comparison

if TYPE_CHECKING:
    from ryan_library.functions.live_dashboard import LiveWorkflowDashboard
    from ryan_library.functions.loguru_helpers import LogQueue


# ARR storm-duration sequence in minutes; see the TUFLOW scripts README for provenance.
STANDARD_DURATIONS_MINUTES: tuple[int, ...] = (
    10,
    15,
    20,
    25,
    30,
    45,
    60,
    90,
    120,
    180,
    270,
    360,
    540,
    720,
    1080,
    1440,
    1800,
    2160,
    2880,
    4320,
    5760,
    7200,
    8640,
    10080,
)


def _duration_minutes(value: object) -> float:
    """Normalize a duration-column value (including short minute labels)."""
    text = str(value).strip().lower()
    try:
        minutes = float(text.removesuffix("m"))
    except ValueError:
        minutes = TuflowStringParser.normalize_duration_value(value)
    return minutes if isfinite(minutes) and minutes > 0 else float("nan")


def _mean_coverage_findings(
    duration_rows: DataFrame,
    peak_rows: DataFrame,
    standard_durations: Sequence[int],
    expected_tp_count: int,
) -> DataFrame:
    """Attach coverage findings using every duration in the same report group."""
    if type(expected_tp_count) is not int or expected_tp_count < 1:
        msg = "expected_tp_count must be a positive integer, for example 10."
        raise ValueError(msg)
    if not standard_durations or any(type(value) is not int or value <= 0 for value in standard_durations):
        msg = "standard_durations must contain positive integer minutes, for example (30, 60, 90)."
        raise ValueError(msg)
    standards = sorted(set(standard_durations))
    keys = ["aep_text", "Location", "Type", "trim_runcode"]
    findings: list[dict[str, Any]] = []
    for key, group in duration_rows.groupby(keys, observed=True, dropna=False):
        minutes = group.get("duration_text", Series(index=group.index, dtype="object")).map(_duration_minutes)
        tested = sorted({float(value) for value in minutes.dropna()})
        minimum = min(tested) if tested else float("nan")
        maximum = max(tested) if tested else float("nan")
        missing = [value for value in standards if minimum < value < maximum and value not in tested]
        unexpected = [value for value in tested if value not in standards]
        # #238 checks the observed TP/file population, whereas WP03's
        # count_TP explicitly counts only finite hydraulic contributors.
        finite_counts = pd.to_numeric(group.get("count_TP", Series(index=group.index, dtype="float")), errors="coerce")
        unusable_counts = pd.to_numeric(
            group.get("count_unusable_TP", Series(data=0, index=group.index, dtype="int64")),
            errors="coerce",
        )
        observed_counts = finite_counts + unusable_counts
        bad_bins: list[str] = []
        unusable_bins: list[str] = []
        labels = group.get("duration_text", Series("unknown", index=group.index, dtype="object"))
        for label, count, unusable in zip(labels, observed_counts, unusable_counts, strict=True):
            if pd.isna(count) or count != expected_tp_count:
                count_text = "unknown" if pd.isna(count) else f"{count:g}"
                bad_bins.append(f"{label}: {count_text}")
            if pd.notna(unusable) and unusable > 0:
                unusable_bins.append(f"{label}: {unusable:g} unusable")
        duration_notes: list[str] = []
        if missing:
            duration_notes.append("Missing intermediate durations (min): " + ", ".join(map(str, missing)))
        if unexpected:
            duration_notes.append("Non-standard durations (min): " + ", ".join(f"{value:g}" for value in unexpected))
        if minutes.isna().any():
            duration_notes.append("Unrecognised or missing duration; coverage may be incomplete")
        findings.append(
            {
                **dict(zip(keys, key, strict=True)),
                "min_duration_tested_minutes": minimum,
                "max_duration_tested_minutes": maximum,
                "durations_tested_minutes": ", ".join(f"{value:g}" for value in tested),
                "missing_durations_minutes": ", ".join(map(str, missing)),
                "tp_bin_warning": f"WARNING: Expected {expected_tp_count} storms per duration; " + "; ".join(bad_bins)
                if bad_bins
                else "",
                "duration_coverage_warning": "WARNING: " + "; ".join(duration_notes) if duration_notes else "",
                "hydraulic_population_warning": (
                    "WARNING: Invalid hydraulic observations; " + "; ".join(unusable_bins) if unusable_bins else ""
                ),
            }
        )
    result = peak_rows.merge(DataFrame(findings), on=keys, how="left", validate="one_to_one")
    boundary_warnings: list[str] = []
    peak_durations = result.get(
        "mean_Duration", result.get("duration_text", Series(index=result.index, dtype="object"))
    )
    for duration, minimum, maximum in zip(
        peak_durations, result["min_duration_tested_minutes"], result["max_duration_tested_minutes"], strict=True
    ):
        peak = _duration_minutes(duration)
        bounds: list[str] = []
        if peak == minimum:
            bounds.append("minimum")
        if peak == maximum:
            bounds.append("maximum")
        boundary_warnings.append(
            "WARNING: Peak sourced from " + " and ".join(bounds) + " tested duration"
            if bounds
            else ("WARNING: Peak duration unavailable" if not isfinite(peak) else "")
        )
    result["peak_duration_warning"] = boundary_warnings
    warning_columns = [
        "peak_duration_warning",
        "tp_bin_warning",
        "duration_coverage_warning",
        "hydraulic_population_warning",
    ]
    has_warnings = (result[warning_columns] != "").any(axis=1)
    result["findings_status"] = has_warnings.map({True: "WARNING", False: "OK"})
    result.attrs["coverage_settings"] = {
        "Expected storms per duration": str(expected_tp_count),
        "Standard duration schedule (minutes)": ", ".join(map(str, standards)),
        "Duration coverage rule": "Check missing standard durations strictly between each group's sampled bounds.",
    }
    return result


def _ordered_columns(
    df: DataFrame,
    column_groups: Sequence[Sequence[str]],
    info_columns: Sequence[str],
) -> list[str]:
    """Return a column order keeping identifiers first and meta-data last."""
    ordered: list[str] = []
    for group in column_groups:
        ordered.extend([column for column in group if column in df.columns])

    remaining: list[str] = [column for column in df.columns if column not in ordered and column not in info_columns]
    ordered.extend(remaining)
    ordered.extend([column for column in info_columns if column in df.columns])
    return ordered


def _select_internal_names_for_group(
    group: DataFrame,
    *,
    median_rank: params.MedianRank = params.MIDDLE.UPPER_MIDDLE,
    mean_representative: params.MeanRepresentative = params.MEAN.NEAREST_LOWER,
) -> tuple[object, object]:
    """Compatibility helper returning the same deterministic finite event choices."""
    if "internalName" not in group.columns or "AbsMax" not in group.columns:
        return pd.NA, pd.NA

    ordered = finite_sorted_rows(group=group, value_column="AbsMax")
    if ordered.empty:
        return pd.NA, pd.NA

    median_position = middle_position(len(ordered), median_rank)
    mean_position = nearest_mean_position(ordered["AbsMax"], mean_representative=mean_representative)
    return ordered["internalName"].iloc[median_position], ordered["internalName"].iloc[mean_position]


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


def find_aep_dur_max(aggregated_df: DataFrame) -> DataFrame:
    """Select finite duration peaks and count contributing events, not repeated group sizes."""
    groups = ["aep_text", "duration_text", "Location", "Type", "trim_runcode"]
    aep_groups = ["aep_text", "Location", "Type", "trim_runcode"]
    try:
        df = aggregated_df.copy().reset_index(drop=True)
        numeric = pd.to_numeric(arg=df["AbsMax"], errors="coerce")
        valid_mask = numeric.notna() & numeric.abs().ne(float("inf"))
        observed_counts = df.groupby(by=groups, observed=True).size().rename("_observed_TP").reset_index()
        valid = df.loc[valid_mask].copy()
        if valid.empty:
            logger.warning("No finite POMM observations found for duration peak selection.")
            return DataFrame()
        valid["AbsMax"] = numeric.loc[valid_mask]
        valid = finite_sorted_rows(group=valid, value_column="AbsMax")
        valid_counts = valid.groupby(by=groups, observed=True).size().rename("count_TP").reset_index()
        idx: Series = valid.groupby(by=groups, observed=True)["AbsMax"].idxmax()
        selected = valid.loc[idx].reset_index(drop=True)
        selected = selected.merge(right=valid_counts, on=groups, how="left")
        selected = selected.merge(right=observed_counts, on=groups, how="left")
        selected["count_unusable_TP"] = selected["_observed_TP"] - selected["count_TP"]
        selected["tp_population_status"] = selected["count_unusable_TP"].map(lambda count: "PARTIAL" if count else "OK")
        for field in ("count_TP", "count_unusable_TP"):
            target = "count_TP_aep" if field == "count_TP" else "count_unusable_TP_aep"
            selected[target] = selected.groupby(by=aep_groups, observed=True)[field].transform("sum").astype("Int64")
        selected["count_duration"] = (
            selected.groupby(by=aep_groups, observed=True)["duration_text"].transform("nunique").astype("Int64")
        )
        duration_counts = (
            observed_counts.groupby(by=aep_groups, observed=True)["duration_text"]
            .nunique()
            .rename("_observed_durations")
            .reset_index()
        )
        selected = selected.merge(right=duration_counts, on=aep_groups, how="left")
        selected["count_duration_unusable"] = (selected["_observed_durations"] - selected["count_duration"]).astype(
            "Int64"
        )
        observed_aep = (
            observed_counts.groupby(by=aep_groups, observed=True)["_observed_TP"]
            .sum()
            .rename("_observed_TP_aep")
            .reset_index()
        )
        selected = selected.merge(right=observed_aep, on=aep_groups, how="left")
        # Includes all-invalid duration bins which have no selected peak row.
        selected["count_unusable_TP_aep"] = (selected["_observed_TP_aep"] - selected["count_TP_aep"]).astype("Int64")
        selected = selected.drop(columns=["_observed_TP", "_observed_durations", "_observed_TP_aep"])
        if bool((~valid_mask).any()):
            logger.warning("Discarded {} unusable POMM peak records.", int((~valid_mask).sum()))
        return selected
    except KeyError as exc:
        logger.error("Missing expected columns for AEP-duration POMM maxima: {}", exc)
        return DataFrame()


def find_aep_max(aep_dur_max: DataFrame) -> DataFrame:
    """Select governing finite duration without replacing TP counts with bin counts."""
    groups = ["aep_text", "Location", "Type", "trim_runcode"]
    try:
        df = aep_dur_max.copy().reset_index(drop=True)
        if "count_TP_aep" not in df.columns:
            if "count_TP" in df.columns:
                df["count_TP_aep"] = df.groupby(by=groups, observed=True)["count_TP"].transform("sum").astype("Int64")
            else:
                df["count_TP_aep"] = pd.Series(pd.NA, index=df.index, dtype="Int64")
        if "count_duration" not in df.columns:
            df["count_duration"] = (
                df.groupby(by=groups, observed=True)["duration_text"].transform("nunique").astype("Int64")
            )
        valid = finite_sorted_rows(group=df, value_column="AbsMax")
        if valid.empty:
            return DataFrame()
        idx: Series = valid.groupby(by=groups, observed=True)["AbsMax"].idxmax()
        result = valid.loc[idx].reset_index(drop=True)
        logger.info("Selected AEP maxima while retaining contributing event counts.")
        return result
    except KeyError as exc:
        logger.error("Missing expected columns for AEP POMM maxima: {}", exc)
        return DataFrame()


def save_to_excel(
    aep_dur_max: DataFrame,
    aep_max: DataFrame,
    aggregated_df: DataFrame,
    output_path: Path,
    include_pomm: bool = True,
    timestamp: str | None = None,
    aep_dur_sheet_name: str = "aep-dur-max",
    aep_sheet_name: str = "aep-max",
    *,
    selection: params.Policy | None = None,
    statistic: Literal["mean", "median"] | None = None,
    median_rank: params.MedianRank = params.MIDDLE.UPPER_MIDDLE,
    mean_representative: params.MeanRepresentative = params.MEAN.NEAREST_LOWER,
    critical_ranking: params.CriticalRanking = params.RANK.REPRESENTATIVE,
) -> None:
    """Save peak DataFrames to an Excel file."""
    logger.info("Output path: {}", output_path)
    registry: ColumnMetadataRegistry = ColumnMetadataRegistry.default()
    metadata_rows: Mapping[str, str] = _build_metadata_rows(
        timestamp=timestamp,
        include_pomm=include_pomm,
        aep_dur_max=aep_dur_max,
        aep_max=aep_max,
        aggregated_df=aggregated_df,
        aep_dur_sheet_name=aep_dur_sheet_name,
        aep_sheet_name=aep_sheet_name,
        statistic=statistic,
        median_rank=median_rank,
        mean_representative=mean_representative,
        critical_ranking=critical_ranking,
    )

    if selection is not None:
        metadata_rows = {
            **metadata_rows,
            "Selection": selection.describe(),
            "Population": "Finite AbsMax values including zeroes. Exclusions are counted separately.",
            "Duration statistic": f"{selection.statistic} of AbsMax.",
            "Representative event": f"{selection.representative} applied to AbsMax. Source fields stay blank for none.",
            "Critical duration ranking": f"Highest {selection.critical_ranking} value. First duration row wins ties.",
        }

    sheet_frames: dict[str, DataFrame] = {
        aep_dur_sheet_name: aep_dur_max,
        aep_sheet_name: aep_max,
    }
    sheet_order: list[str] = [aep_dur_sheet_name, aep_sheet_name]
    sheet_dfs: list[DataFrame] = [aep_dur_max, aep_max]

    if include_pomm:
        sheet_frames["POMM"] = aggregated_df
        sheet_order.append("POMM")
        sheet_dfs.append(aggregated_df)

    data_dictionary_df: DataFrame = _build_data_dictionary(
        registry=registry,
        sheet_frames=sheet_frames,
        metadata_rows=metadata_rows,
    )

    sheet_order.append(DATA_DICTIONARY_SHEET_NAME)
    sheet_dfs.append(data_dictionary_df)

    ExcelExporter().export_dataframes(
        export_dict={
            output_path.stem: {
                "dataframes": sheet_dfs,
                "sheets": sheet_order,
            }
        },
        output_directory=output_path.parent,
        file_name=output_path.name,
    )

    logger.info("Peak data exported to {}", output_path)


def _build_metadata_rows(
    timestamp: str | None,
    include_pomm: bool,
    aep_dur_max: DataFrame,
    aep_max: DataFrame,
    aggregated_df: DataFrame,
    aep_dur_sheet_name: str,
    aep_sheet_name: str,
    *,
    statistic: Literal["mean", "median"] | None = None,
    median_rank: params.MedianRank = params.MIDDLE.UPPER_MIDDLE,
    mean_representative: params.MeanRepresentative = params.MEAN.NEAREST_LOWER,
    critical_ranking: params.CriticalRanking = params.RANK.REPRESENTATIVE,
) -> Mapping[str, str]:
    """Return ordered metadata rows for the data dictionary sheet."""
    generated_at: str = datetime.now(UTC).astimezone().isoformat(timespec="seconds")
    metadata: dict[str, str] = {
        "Generated at": generated_at,
        "Filename timestamp": timestamp or "not supplied",
        "Generator module": __name__,
        "ryan-tools version": get_tools_version(package="ryan-tools"),
        "Include POMM sheet": "Yes" if include_pomm else "No",
        f"{aep_dur_sheet_name} rows": str(len(aep_dur_max)),
        f"{aep_sheet_name} rows": str(len(aep_max)),
    }

    if include_pomm:
        metadata["POMM rows"] = str(len(aggregated_df))

    metadata.update(aep_max.attrs.get("coverage_settings", {}))
    if statistic is not None:
        metadata["Population"] = (
            "Finite AbsMax observations contribute, including zeroes. "
            "Missing or nonfinite observations are excluded and counted separately."
        )
        metadata["Representative value ties"] = (
            "Equal values are ordered by TP number, TP label, run name and file where available. "
            "Identical keys preserve input order."
        )
        if statistic == "mean":
            metadata["Duration statistic"] = (
                "Arithmetic mean of finite AbsMax values, with an additional mean excluding zeroes."
            )
            selection = {
                params.MEAN.NEAREST_LOWER: (
                    "The TP nearest the inclusive arithmetic mean. Equal distances select the lower value."
                ),
                params.MEAN.NEAREST_UPPER: (
                    "The TP nearest the inclusive arithmetic mean. Equal distances select the higher value."
                ),
                params.MEAN.AT_OR_BELOW: "The TP with the largest AbsMax at or below the inclusive arithmetic mean.",
                params.MEAN.AT_OR_ABOVE: "The TP with the smallest AbsMax at or above the inclusive arithmetic mean.",
            }[params.MEAN(mean_representative)]
            metadata["Representative event"] = f"{selection} mean_PeakFlow is the selected event's AbsMax."
            ranking_column = _mean_ranking_column(critical_ranking)
            metadata["Critical duration ranking"] = (
                f"Maximum {ranking_column} across durations. Equal maxima keep the first duration summary row."
            )
        else:
            upper = params.MIDDLE(median_rank) is params.MIDDLE.UPPER_MIDDLE
            rank, position = ("upper-middle", "sixth") if upper else ("lower-middle", "fifth")
            metadata["Duration statistic"] = f"{rank.capitalize()} finite AbsMax ({position} when ten TPs contribute)."
            metadata["Representative event"] = f"The actual TP at the {rank} rank. Its AbsMax is MedianAbsMax."
            metadata["Critical duration ranking"] = (
                "Maximum MedianAbsMax across durations. Equal maxima follow available TP and source keys, "
                "then duration summary order."
            )

    if "directory_path" in aggregated_df.columns:
        try:
            directories_series: Series[Any] = aggregated_df["directory_path"].dropna()
        except AttributeError:
            directories_series = Series(dtype="string")
        unique_directories: list[str] = sorted({str(Path(dir_value)) for dir_value in directories_series.unique()})
        if unique_directories:
            metadata["Source directories"] = "\n".join(unique_directories)

    return metadata


def _build_data_dictionary(
    registry: ColumnMetadataRegistry,
    sheet_frames: Mapping[str, DataFrame],
    metadata_rows: Mapping[str, str],
) -> DataFrame:
    """Build the DataFrame backing the data dictionary worksheet."""
    return build_data_dictionary(
        registry=registry,
        sheet_frames=sheet_frames,
        metadata_rows=metadata_rows,
    )


def save_peak_report(
    aggregated_df: DataFrame,
    script_directory: Path,
    timestamp: str,
    suffix: str = "_peaks.xlsx",
    include_pomm: bool = True,
) -> None:
    """Save peak data tables to an Excel file."""
    aep_dur_max: DataFrame = find_aep_dur_max(aggregated_df=aggregated_df)
    aep_max: DataFrame = find_aep_max(aep_dur_max=aep_dur_max)
    output_filename: str = f"{timestamp}{suffix}"
    output_path: Path = script_directory / output_filename
    logger.info("Starting export of peak report to {}", output_path)
    save_to_excel(
        aep_dur_max=aep_dur_max,
        aep_max=aep_max,
        aggregated_df=aggregated_df,
        output_path=output_path,
        include_pomm=include_pomm,
        timestamp=timestamp,
    )
    logger.info("Completed peak report export to {}", output_path)


def find_aep_dur_median(
    aggregated_df: DataFrame,
    *,
    median_rank: params.MedianRank = params.MIDDLE.UPPER_MIDDLE,
    mean_representative: params.MeanRepresentative = params.MEAN.NEAREST_LOWER,
) -> DataFrame:
    """Return finite-member statistics and representative events for each duration group."""
    median_rank = params.MIDDLE(median_rank)
    mean_representative = params.MEAN(mean_representative)
    group_cols: list[str] = [
        "aep_text",
        "duration_text",
        "Location",
        "Type",
        "trim_runcode",
    ]
    rows: list[dict[str, Any]] = []
    median_df: DataFrame = DataFrame()
    try:
        # The statistics helper computes observed and usable counts itself.
        # Avoid copying the full event table and grouping it just to add an
        # unused intermediate count. Require the statistic column as before.
        if "AbsMax" not in aggregated_df.columns:
            msg = "AbsMax"
            raise KeyError(msg)
        for _, grp in aggregated_df.groupby(by=group_cols, observed=True):
            # This outer group already identifies one duration. The report
            # calculates AEP-wide counts below, so no nested grouping is needed.
            stats_dict = summarise_duration_statistics(
                durgrp=grp,
                stat_col="AbsMax",
                tp_col="tp_text",
                dur_col="duration_text",
                median_rank=median_rank,
                mean_representative=mean_representative,
            )
            row: dict[str, Any] = {
                "aep_text": grp["aep_text"].iloc[0],
                "duration_text": grp["duration_text"].iloc[0],
                "Location": grp["Location"].iloc[0],
                "Type": grp["Type"].iloc[0],
                "trim_runcode": grp["trim_runcode"].iloc[0],
            }
            row.update(stats_dict)
            if "internalName" in grp.columns:
                # Normal processing gets both identifiers directly from the
                # same already-selected statistical records. The fallback is
                # retained for old/custom median helpers returning no metadata.
                if "median_internalName" in row and "mean_internalName" in row:
                    row["internalName"] = row.pop("median_internalName")
                else:
                    median_name, mean_name = _select_internal_names_for_group(
                        grp, median_rank=median_rank, mean_representative=mean_representative
                    )
                    row["internalName"] = median_name
                    row["mean_internalName"] = mean_name
            if "median_file" in row:
                row["file"] = row.pop("median_file")
            row["MedianAbsMax"] = row.pop("median")
            rows.append(row)
        median_df = DataFrame(rows)
        if not median_df.empty:
            # Normalise TP / duration text so the "mean storm equals median storm" flag is stable.
            def _normalize_tp(value: object) -> object:
                if pd.isna(cast("Any", value)):
                    return pd.NA
                normalized: str | None = TuflowStringParser.normalize_tp_label(value)
                return pd.NA if normalized is None else normalized

            for column in ("median_TP", "mean_TP"):
                if column in median_df.columns:
                    median_df[column] = median_df[column].apply(cast("Callable[[object], Any]", _normalize_tp))

            mean_storm_matches: Series[bool] = pd.Series(False, index=median_df.index)
            required_cols: set[str] = {
                "median_duration",
                "mean_Duration",
                "median_TP",
                "mean_TP",
            }
            if required_cols.issubset(median_df.columns):
                median_duration_norm: Series[float] = median_df["median_duration"].map(
                    TuflowStringParser.normalize_duration_value
                )
                mean_duration_norm: Series[float] = median_df["mean_Duration"].map(
                    TuflowStringParser.normalize_duration_value
                )
                duration_match: Series[bool] = median_duration_norm.eq(other=mean_duration_norm)
                # Pandas object columns containing pd.NA raise during direct
                # equality; nullable strings preserve missing TP identifiers.
                median_tp: Series = median_df["median_TP"].astype("string")
                mean_tp: Series = median_df["mean_TP"].astype("string")
                tp_match: Series[bool] = median_tp.eq(other=mean_tp).fillna(value=False).astype(bool)
                mean_storm_matches = (duration_match & tp_match).fillna(value=False)

            median_df["mean_storm_is_median_storm"] = mean_storm_matches
            count_group_cols: list[str] = [
                col for col in ("aep_text", "Location", "Type", "trim_runcode") if col in median_df.columns
            ]
            if count_group_cols and "count_TP" in median_df.columns:
                count_numeric: Series = pd.to_numeric(arg=median_df["count_TP"], errors="coerce")
                median_df["count_TP"] = count_numeric.astype(dtype="Int64")
                median_df["_count_numeric"] = count_numeric.fillna(value=0)
                median_df["count_TP_aep"] = (
                    median_df.groupby(by=count_group_cols, observed=True)["_count_numeric"]
                    .transform(func="sum")
                    .astype(dtype="Int64")
                )
                median_df["_valid_duration"] = median_df["_count_numeric"].gt(0).astype("Int64")
                median_df["count_duration"] = (
                    median_df.groupby(by=count_group_cols, observed=True)["_valid_duration"]
                    .transform(func="sum")
                    .astype(dtype="Int64")
                )
                median_df["count_duration_unusable"] = (
                    median_df.groupby(by=count_group_cols, observed=True)["_valid_duration"].transform("size")
                    - median_df["count_duration"]
                ).astype("Int64")
                if "count_unusable_TP" in median_df.columns:
                    median_df["_unusable_numeric"] = pd.to_numeric(
                        arg=median_df["count_unusable_TP"], errors="coerce"
                    ).fillna(value=0)
                    median_df["count_unusable_TP_aep"] = (
                        median_df.groupby(by=count_group_cols, observed=True)["_unusable_numeric"]
                        .transform("sum")
                        .astype("Int64")
                    )
                median_df = median_df.drop(
                    columns=["_count_numeric", "_valid_duration", "_unusable_numeric"], errors="ignore"
                )

            id_columns: list[str] = [
                "aep_text",
                "duration_text",
                "Location",
                "Type",
                "trim_runcode",
                "internalName",
            ]
            mean_columns: list[str] = [
                "mean_including_zeroes",
                "mean_excluding_zeroes",
                "mean_PeakFlow",
                "mean_Duration",
                "mean_TP",
            ]
            median_columns: list[str] = ["MedianAbsMax", "median_duration", "median_TP"]
            info_columns: list[str] = [
                "low",
                "high",
                "count_TP",
                "count_unusable_TP",
                "count_TP_aep",
                "count_unusable_TP_aep",
                "count_duration",
                "count_duration_unusable",
                "tp_population_status",
                "mean_storm_is_median_storm",
            ]

            ordered_cols: list[str] = _ordered_columns(
                df=median_df,
                column_groups=(id_columns, mean_columns, median_columns),
                info_columns=info_columns,
            )

            median_df = median_df[ordered_cols]
        logger.info("Created 'aep_dur_median' DataFrame with median records for each AEP-Duration group.")
    except KeyError as e:
        logger.error("Missing expected columns for 'aep_dur_median' grouping: {}", e)
        median_df = DataFrame()
    return median_df


def find_aep_median_max(aep_dur_median: DataFrame) -> DataFrame:
    """Return rows representing the maximum median for each AEP/Location/Type/RunCode group."""
    group_cols: list[str] = ["aep_text", "Location", "Type", "trim_runcode"]
    try:
        df: DataFrame = aep_dur_median.copy().reset_index(drop=True)
        if "count_TP_aep" not in df.columns:
            if "count_TP" in df.columns:
                df["count_TP_aep"] = (
                    df.groupby(by=group_cols, observed=True)["count_TP"].transform("sum").astype("Int64")
                )
            else:
                df["count_TP_aep"] = pd.Series(pd.NA, index=df.index, dtype="Int64")
        if "count_duration" not in df.columns:
            df["count_duration"] = (
                df.groupby(by=group_cols, observed=True)["duration_text"].transform("nunique").astype("Int64")
            )
        valid = finite_sorted_rows(group=df, value_column="MedianAbsMax")
        if valid.empty:
            return DataFrame()
        idx: Series = valid.groupby(by=group_cols, observed=True)["MedianAbsMax"].idxmax()
        aep_med_max: DataFrame = valid.loc[idx].reset_index(drop=True)
        mean_value_columns: list[str] = [
            column
            for column in (
                "mean_including_zeroes",
                "mean_excluding_zeroes",
                "mean_PeakFlow",
                "mean_Duration",
                "mean_TP",
            )
            if column in aep_dur_median.columns
        ]
        if mean_value_columns:
            mean_df: DataFrame = aep_dur_median.copy()
            if "mean_PeakFlow" not in mean_df.columns:
                return DataFrame()
            mean_df["_mean_peakflow_numeric"] = pd.to_numeric(arg=mean_df["mean_PeakFlow"], errors="coerce")
            mean_df = mean_df[
                mean_df["_mean_peakflow_numeric"].notna() & mean_df["_mean_peakflow_numeric"].abs().ne(float("inf"))
            ]
            if not mean_df.empty:
                # When the mean columns are present we track the rows that best represent
                # the maximum mean independently from the median selection above.
                idx_mean: Series = (
                    mean_df[mean_df["_mean_peakflow_numeric"].notna()]
                    .groupby(by=group_cols, observed=True)["_mean_peakflow_numeric"]
                    .idxmax()
                )
                merge_columns: list[str] = mean_value_columns.copy()
                for field in ("mean_internalName", "mean_file"):
                    if field in aep_dur_median.columns:
                        merge_columns.append(field)
                if "mean_storm_is_median_storm" in aep_dur_median.columns:
                    merge_columns.append("mean_storm_is_median_storm")
                mean_subset: DataFrame = mean_df.loc[idx_mean, group_cols + merge_columns]
                aep_med_max = aep_med_max.drop(columns=merge_columns, errors="ignore")
                aep_med_max = aep_med_max.merge(right=mean_subset, on=group_cols, how="left")
            mean_df = mean_df.drop(columns=["_mean_peakflow_numeric"], errors="ignore")
        if not aep_med_max.empty:
            id_columns: list[str] = [
                "aep_text",
                "duration_text",
                "Location",
                "Type",
                "trim_runcode",
                "internalName",
            ]
            mean_columns: list[str] = [
                "mean_including_zeroes",
                "mean_excluding_zeroes",
                "mean_PeakFlow",
                "mean_Duration",
                "mean_TP",
            ]
            median_columns: list[str] = ["MedianAbsMax", "median_duration", "median_TP"]
            info_columns: list[str] = [
                "low",
                "high",
                "count_TP",
                "count_unusable_TP",
                "count_TP_aep",
                "count_unusable_TP_aep",
                "count_duration",
                "count_duration_unusable",
                "tp_population_status",
                "mean_storm_is_median_storm",
            ]

            ordered_cols: list[str] = _ordered_columns(
                df=aep_med_max,
                column_groups=(id_columns, mean_columns, median_columns),
                info_columns=info_columns,
            )

            aep_med_max = aep_med_max[ordered_cols]
        logger.info("Created 'aep_median_max' DataFrame with maximum median records for each AEP group.")
    except KeyError as e:
        logger.error("Missing expected columns for 'aep_median_max' grouping: {}", e)
        aep_med_max = DataFrame()
    return aep_med_max


def find_aep_dur_mean(
    aggregated_df: DataFrame, *, mean_representative: params.MeanRepresentative = params.MEAN.NEAREST_LOWER
) -> DataFrame:
    """Return mean statistics and representative events for each duration group."""
    aep_dur_median: DataFrame = find_aep_dur_median(
        aggregated_df=aggregated_df, mean_representative=mean_representative
    )
    if aep_dur_median.empty:
        return aep_dur_median

    if "mean_internalName" in aep_dur_median.columns:
        aep_dur_median["internalName"] = aep_dur_median["mean_internalName"]
        aep_dur_median = aep_dur_median.drop(columns=["mean_internalName"], errors="ignore")
    if "mean_file" in aep_dur_median.columns:
        aep_dur_median["file"] = aep_dur_median["mean_file"]
        aep_dur_median = aep_dur_median.drop(columns=["mean_file"], errors="ignore")

    id_columns: list[str] = [
        "aep_text",
        "duration_text",
        "Location",
        "Type",
        "trim_runcode",
        "internalName",
    ]
    mean_columns: list[str] = [
        "mean_including_zeroes",
        "mean_excluding_zeroes",
        "mean_PeakFlow",
        "mean_Duration",
        "mean_TP",
    ]
    info_columns: list[str] = [
        "low",
        "high",
        "count_TP",
        "count_TP_aep",
        "count_duration",
        "mean_storm_is_median_storm",
    ]

    # Keep the mean-focused statistics grouped together; later callers drop any
    # residual median columns so the mean workflow can diverge independently.
    ordered_cols: list[str] = _ordered_columns(
        df=aep_dur_median,
        column_groups=(id_columns, mean_columns),
        info_columns=info_columns,
    )

    return aep_dur_median[ordered_cols]


def _mean_ranking_column(critical_ranking: params.CriticalRanking) -> str:
    """Return the column containing the selected critical-duration measure."""
    if params.RANK(critical_ranking) is params.RANK.STATISTIC:
        return "mean_including_zeroes"
    return "mean_PeakFlow"


def find_aep_mean_max(
    aep_dur_mean: DataFrame,
    *,
    standard_durations: Sequence[int] = STANDARD_DURATIONS_MINUTES,
    expected_tp_count: int = 10,
    use_selection: bool = False,
    critical_ranking: params.CriticalRanking = params.RANK.REPRESENTATIVE,
) -> DataFrame:
    """Rank durations by the adopted event value or the calculated inclusive mean."""
    ranking_column = "ranking_value" if use_selection else _mean_ranking_column(critical_ranking)
    group_cols: list[str] = ["aep_text", "Location", "Type", "trim_runcode"]
    try:
        df: DataFrame = aep_dur_mean.copy()
        if ranking_column not in df.columns:
            logger.error("'{}' column not present for mean analysis. Returning empty DataFrame.", ranking_column)
            return DataFrame()

        df["_mean_ranking_numeric"] = pd.to_numeric(arg=df[ranking_column], errors="coerce")
        if "count_TP" in df.columns:
            df["_count_numeric"] = pd.to_numeric(arg=df["count_TP"], errors="coerce").fillna(value=0)
        else:
            df["_count_numeric"] = pd.Series(data=0, index=df.index, dtype="Int64")
        df["count_TP_aep"] = (
            df.groupby(by=group_cols, observed=True)["_count_numeric"].transform(func="sum").astype(dtype="Int64")
        )
        df["_valid_duration"] = df["_count_numeric"].gt(0).astype("Int64")
        df["count_duration"] = (
            df.groupby(by=group_cols, observed=True)["_valid_duration"].transform("sum").astype("Int64")
        )
        df["count_duration_unusable"] = (
            df.groupby(by=group_cols, observed=True)["_valid_duration"].transform("size") - df["count_duration"]
        ).astype("Int64")
        if "count_unusable_TP" in df.columns:
            df["count_unusable_TP_aep"] = (
                df.groupby(by=group_cols, observed=True)["count_unusable_TP"].transform("sum").astype("Int64")
            )

        valid_df: DataFrame = df[
            df["_mean_ranking_numeric"].notna() & df["_mean_ranking_numeric"].abs().ne(float("inf"))
        ]
        if valid_df.empty:
            logger.warning("No valid mean peak flow values found. Returning empty DataFrame.")
            return DataFrame()

        idx: Series = valid_df.groupby(by=group_cols, observed=True)["_mean_ranking_numeric"].idxmax()
        aep_mean_max: DataFrame = df.loc[idx].drop(
            columns=["_mean_ranking_numeric", "_count_numeric", "_valid_duration"]
        )
        aep_mean_max = aep_mean_max.reset_index(drop=True)

        if not aep_mean_max.empty:
            aep_mean_max = _mean_coverage_findings(df, aep_mean_max, standard_durations, expected_tp_count)
            id_columns: list[str] = [
                "aep_text",
                "duration_text",
                "Location",
                "Type",
                "trim_runcode",
                "internalName",
            ]
            mean_columns: list[str] = [
                "mean_including_zeroes",
                "mean_excluding_zeroes",
                "mean_PeakFlow",
                "mean_Duration",
                "mean_TP",
            ]
            info_columns: list[str] = [
                "low",
                "high",
                "count_TP",
                "count_unusable_TP",
                "count_TP_aep",
                "count_unusable_TP_aep",
                "count_duration",
                "count_duration_unusable",
                "tp_population_status",
                "mean_storm_is_median_storm",
            ]

            ordered_cols: list[str] = _ordered_columns(
                df=aep_mean_max,
                column_groups=(id_columns, mean_columns),
                info_columns=info_columns,
            )

            aep_mean_max = aep_mean_max[ordered_cols]

        logger.info("Created 'aep_mean_max' DataFrame with maximum mean records for each AEP group.")
    except KeyError as e:
        logger.error("Missing expected columns for 'aep_mean_max' grouping: {}", e)
        aep_mean_max = DataFrame()
    return aep_mean_max


def _remove_columns_containing(df: DataFrame, substrings: tuple[str, ...]) -> DataFrame:
    """Return ``df`` without columns that include any ``substrings``."""
    filtered_df: DataFrame = df.copy()
    if filtered_df.empty:
        return filtered_df

    columns_to_drop: list[str] = [
        column for column in filtered_df.columns if any(substring in column.lower() for substring in substrings)
    ]
    if columns_to_drop:
        filtered_df = filtered_df.drop(columns=columns_to_drop, errors="ignore")
    return filtered_df


def _median_only_columns(df: DataFrame) -> DataFrame:
    """Return a DataFrame containing only median-focused columns."""
    return _remove_columns_containing(df=df, substrings=("mean",))


def _mean_only_columns(df: DataFrame) -> DataFrame:
    """Return a DataFrame containing only mean-focused columns."""
    return _remove_columns_containing(df=df, substrings=("median",))


def selection_rows(aggregated_df: DataFrame, selection: params.Policy) -> DataFrame:
    """Keep the calculated peak and its optional actual event distinct for each duration."""
    keys = ["aep_text", "duration_text", "Location", "Type", "trim_runcode"]
    rows: list[dict[str, Any]] = []
    for _, group in aggregated_df.groupby(keys, observed=True):
        ordered = finite_sorted_rows(group, "AbsMax")
        row = {key: group[key].iloc[0] for key in keys}
        row.update(
            count_TP=len(ordered),
            count_unusable_TP=len(group) - len(ordered),
            tp_population_status="UNUSABLE" if ordered.empty else ("OK" if len(group) == len(ordered) else "PARTIAL"),
            statistic_value=None,
            representative_value=None,
            ranking_value=None,
            representative_TP=None,
            internalName=None,
            file=None,
        )
        if not ordered.empty:
            result = selection.summarise(ordered["AbsMax"].tolist())
            row.update(
                statistic_value=result.value,
                representative_value=result.selected_value,
                ranking_value=result.ranking_value(selection.critical_ranking.value),
            )
            if result.index is not None:
                event = ordered.iloc[result.index]
                row.update(
                    representative_TP=event["tp_text"], internalName=event.get("internalName"), file=event.get("file")
                )
        rows.append(row)
    return DataFrame(rows)


def select_pomm_peaks(
    aggregated_df: DataFrame,
    selection: params.Policy,
    *,
    standard_durations: Sequence[int] = STANDARD_DURATIONS_MINUTES,
    expected_tp_count: int = 10,
) -> PeakSelectionResult:
    """Return calculated and representative peaks by duration, with independent critical ranking."""
    durations = selection_rows(aggregated_df, selection) if not aggregated_df.empty else DataFrame()
    critical = (
        find_aep_mean_max(
            durations, standard_durations=standard_durations, expected_tp_count=expected_tp_count, use_selection=True
        )
        if not durations.empty
        else DataFrame()
    )
    return PeakSelectionResult(selection, durations, critical)


def compare_pomm_peaks(
    aggregated_df: DataFrame,
    selections: Mapping[str, params.Policy],
    *,
    standard_durations: Sequence[int] = STANDARD_DURATIONS_MINUTES,
    expected_tp_count: int = 10,
) -> dict[str, PeakSelectionResult]:
    """Run named selections against one loaded POMM table in the supplied order."""
    validate_selections(selections)
    return {
        name: select_pomm_peaks(
            aggregated_df, selection, standard_durations=standard_durations, expected_tp_count=expected_tp_count
        )
        for name, selection in selections.items()
    }


def _save_comparison(
    aggregated_df: DataFrame,
    script_directory: Path,
    timestamp: str,
    include_pomm: bool,
    selections: Mapping[str, params.Policy],
    standard_durations: Sequence[int],
    expected_tp_count: int,
) -> None:
    results = compare_pomm_peaks(
        aggregated_df, selections, standard_durations=standard_durations, expected_tp_count=expected_tp_count
    )
    write_peak_comparison(
        script_directory / f"{timestamp}_pomm_comparison_peaks.xlsx",
        results,
        population="Finite AbsMax values including zeroes. Exclusions are counted separately.",
        raw=aggregated_df if include_pomm else None,
    )


def _save_selection(
    aggregated_df: DataFrame,
    script_directory: Path,
    timestamp: str,
    include_pomm: bool,
    selection: params.Policy,
    standard_durations: Sequence[int] = STANDARD_DURATIONS_MINUTES,
    expected_tp_count: int = 10,
) -> None:
    """Reuse the peak report's coverage, grouping and workbook machinery."""
    result = select_pomm_peaks(
        aggregated_df, selection, standard_durations=standard_durations, expected_tp_count=expected_tp_count
    )
    save_to_excel(
        result.durations,
        result.critical,
        aggregated_df,
        script_directory / f"{timestamp}_selection_peaks.xlsx",
        include_pomm,
        timestamp,
        "aep-dur-selection",
        "aep-selection-max",
        selection=selection,
    )


def save_peak_report_median(
    aggregated_df: DataFrame,
    script_directory: Path,
    timestamp: str,
    suffix: str = "_med_peaks.xlsx",
    include_pomm: bool = True,
    *,
    selection: params.Policy | None = None,
    median_rank: params.MedianRank = params.MIDDLE.UPPER_MIDDLE,
) -> None:
    """Save median-based peak data tables to an Excel file."""
    if selection is not None:
        _save_selection(aggregated_df, script_directory, timestamp, include_pomm, selection)
        return
    aep_dur_med: DataFrame = find_aep_dur_median(aggregated_df=aggregated_df, median_rank=median_rank)
    aep_med_max: DataFrame = find_aep_median_max(aep_dur_median=aep_dur_med)
    output_filename: str = f"{timestamp}{suffix}"
    output_path: Path = script_directory / output_filename
    logger.info("Starting export of median peak report to {}", output_path)
    aep_dur_med_filtered: DataFrame = _median_only_columns(df=aep_dur_med)
    aep_med_max_filtered: DataFrame = _median_only_columns(df=aep_med_max)
    save_to_excel(
        aep_dur_max=aep_dur_med_filtered,
        aep_max=aep_med_max_filtered,
        aggregated_df=aggregated_df,
        output_path=output_path,
        include_pomm=include_pomm,
        timestamp=timestamp,
        statistic="median",
        median_rank=median_rank,
    )
    logger.info("Completed median peak report export to {}", output_path)


def save_peak_report_mean(
    aggregated_df: DataFrame,
    script_directory: Path,
    timestamp: str,
    suffix: str = "_mean_peaks.xlsx",
    include_pomm: bool = True,
    *,
    selection: params.Policy | None = None,
    selections: Mapping[str, params.Policy] | None = None,
    standard_durations: Sequence[int] = STANDARD_DURATIONS_MINUTES,
    expected_tp_count: int = 10,
    mean_representative: params.MeanRepresentative = params.MEAN.NEAREST_LOWER,
    critical_ranking: params.CriticalRanking = params.RANK.REPRESENTATIVE,
) -> None:
    """Save mean-based peak data tables to an Excel file."""
    if selections is not None:
        if selection is not None:
            msg = "Supply selection or selections."
            raise ValueError(msg)
        _save_comparison(
            aggregated_df, script_directory, timestamp, include_pomm, selections, standard_durations, expected_tp_count
        )
        return
    if selection is not None:
        _save_selection(
            aggregated_df, script_directory, timestamp, include_pomm, selection, standard_durations, expected_tp_count
        )
        return
    aep_dur_mean: DataFrame = find_aep_dur_mean(aggregated_df=aggregated_df, mean_representative=mean_representative)
    aep_mean_max: DataFrame = find_aep_mean_max(
        aep_dur_mean=aep_dur_mean,
        standard_durations=standard_durations,
        expected_tp_count=expected_tp_count,
        critical_ranking=critical_ranking,
    )
    logger.info(
        "Preparing mean peak report. POMM rows: {}, AEP-duration mean rows: {}, AEP mean-max rows: {}.",
        len(aggregated_df),
        len(aep_dur_mean),
        len(aep_mean_max),
    )
    output_filename: str = f"{timestamp}{suffix}"
    output_path: Path = script_directory / output_filename
    logger.info("Starting export of mean peak report to {}", output_path)
    aep_dur_mean_filtered: DataFrame = _mean_only_columns(df=aep_dur_mean)
    aep_mean_max_filtered: DataFrame = _mean_only_columns(df=aep_mean_max)
    save_to_excel(
        aep_dur_max=aep_dur_mean_filtered,
        aep_max=aep_mean_max_filtered,
        aggregated_df=aggregated_df,
        output_path=output_path,
        include_pomm=include_pomm,
        timestamp=timestamp,
        aep_dur_sheet_name="aep-dur-mean",
        aep_sheet_name="aep-mean-max",
        statistic="mean",
        mean_representative=mean_representative,
        critical_ranking=critical_ranking,
    )
    logger.info("Completed mean peak report export to {}", output_path)
