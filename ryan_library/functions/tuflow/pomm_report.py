"""Build and publish POMM peak workbooks from loaded result tables."""

# pyright: reportUnknownMemberType=false, reportUnknownArgumentType=false, reportUnknownVariableType=false
from __future__ import annotations

__lazy_modules__: list[str] = ["pandas"]

from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from loguru import logger
from pandas import DataFrame, Series

from ...classes.column_definitions import DEFAULT_BASE_DEFINITIONS, ColumnDefinition, ColumnMetadataRegistry
from ...classes.suffixes_and_dtypes import Config
from .. import ensemble_settings as params
from ..versioning import get_tools_version
from .peak_comparison import coverage_metadata, write_peak_comparison, write_peak_workbook
from .pomm_statistics import (
    STANDARD_DURATIONS_MINUTES,
    compare_pomm_peaks,
    find_aep_dur_max,
    find_aep_dur_mean,
    find_aep_dur_median,
    find_aep_max,
    find_aep_mean_max,
    find_aep_median_max,
    mean_ranking_column,
    select_pomm_peaks,
)


def _pomm_units() -> tuple[dict[str, ColumnDefinition], dict[str, str]]:
    """Read expected peak units from the processor registry."""
    processor = Config.get_instance().data_types["POMM"]
    columns = {
        name: replace(DEFAULT_BASE_DEFINITIONS[name], unit=unit)
        for name, unit in processor.expected_column_units.items()
        if name in DEFAULT_BASE_DEFINITIONS
    }
    metadata = {
        "Unit evidence": "Dictionary units are expected model units or report calculation units. "
        "Source declarations are not verified by this report. Blank units on peak values and "
        "peak statistics indicate that units depend on Type.",
        "Unlisted Type units": "Unknown. Do not infer units from a missing or unrecognised Type.",
        **{f"Expected unit for Type {name}": unit for name, unit in processor.expected_measurement_units.items()},
    }
    return columns, metadata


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
    if aep_dur_sheet_name == aep_sheet_name:
        msg = "Peak report worksheet names must be distinct."
        raise ValueError(msg)
    logger.info("Output path: {}", output_path)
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

    column_definitions, unit_metadata = _pomm_units()
    write_peak_workbook(
        output_path,
        {aep_dur_sheet_name: aep_dur_max, aep_sheet_name: aep_max},
        raw_tables={"POMM": aggregated_df} if include_pomm else None,
        metadata={**metadata_rows, **unit_metadata},
        registry=ColumnMetadataRegistry(base_definitions={**DEFAULT_BASE_DEFINITIONS, **column_definitions}),
        allow_oversize_fallback=True,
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

    metadata.update(coverage_metadata(aep_max))
    if statistic is not None:
        metadata["Population"] = (
            "Finite AbsMax observations contribute, including zeroes. "
            "Missing or nonfinite observations are excluded and counted separately."
        )
        metadata["Representative value ties"] = (
            "Equal values are ordered by TP number, TP label, run name and file, then available source paths. "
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
            ranking_column = mean_ranking_column(critical_ranking)
            metadata["Critical duration ranking"] = (
                f"Maximum {ranking_column} across durations. Equal maxima keep the first duration summary row."
            )
        else:
            upper = params.MIDDLE(median_rank) is params.MIDDLE.UPPER_MIDDLE
            rank, position = ("upper-middle", "sixth") if upper else ("lower-middle", "fifth")
            metadata["Duration statistic"] = f"{rank.capitalize()} finite AbsMax ({position} when ten TPs contribute)."
            metadata["Representative event"] = f"The actual TP at the {rank} rank. Its AbsMax is MedianAbsMax."
            metadata["Critical duration ranking"] = (
                "Maximum MedianAbsMax across durations. Equal maxima keep the first duration summary row."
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


def save_peak_report(
    aggregated_df: DataFrame,
    script_directory: Path,
    timestamp: str,
    suffix: str = "_peaks.xlsx",
    include_pomm: bool = True,
    *,
    expected_tps: Sequence[str] | None = None,
) -> None:
    """Save peak data tables to an Excel file."""
    aep_dur_max: DataFrame = find_aep_dur_max(aggregated_df=aggregated_df, expected_tps=expected_tps)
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


def _save_comparison(
    aggregated_df: DataFrame,
    script_directory: Path,
    timestamp: str,
    include_pomm: bool,
    selections: Mapping[str, params.Policy],
    standard_durations: Sequence[int],
    expected_tp_count: int,
    expected_tps: Sequence[str] | None,
) -> None:
    results = compare_pomm_peaks(
        aggregated_df,
        selections,
        standard_durations=standard_durations,
        expected_tp_count=expected_tp_count,
        expected_tps=expected_tps,
    )
    column_definitions, unit_metadata = _pomm_units()
    write_peak_comparison(
        script_directory / f"{timestamp}_pomm_comparison_peaks.xlsx",
        results,
        population="Finite AbsMax values including zeroes. Exclusions are counted separately.",
        raw=aggregated_df if include_pomm else None,
        metadata=unit_metadata,
        column_definitions=column_definitions,
    )


def _save_selection(
    aggregated_df: DataFrame,
    script_directory: Path,
    timestamp: str,
    include_pomm: bool,
    selection: params.Policy,
    standard_durations: Sequence[int] = STANDARD_DURATIONS_MINUTES,
    expected_tp_count: int = 10,
    expected_tps: Sequence[str] | None = None,
) -> None:
    """Reuse the peak report's coverage, grouping and workbook machinery."""
    result = select_pomm_peaks(
        aggregated_df,
        selection,
        standard_durations=standard_durations,
        expected_tp_count=expected_tp_count,
        expected_tps=expected_tps,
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
        selection=result.policy,
    )


def save_peak_report_median(
    aggregated_df: DataFrame,
    script_directory: Path,
    timestamp: str,
    suffix: str = "_med_peaks.xlsx",
    include_pomm: bool = True,
    *,
    selection: params.Policy | None = None,
    expected_tps: Sequence[str] | None = None,
    median_rank: params.MedianRank = params.MIDDLE.UPPER_MIDDLE,
) -> None:
    """Save median-based peak data tables to an Excel file."""
    if selection is not None:
        _save_selection(aggregated_df, script_directory, timestamp, include_pomm, selection, expected_tps=expected_tps)
        return
    aep_dur_med: DataFrame = find_aep_dur_median(
        aggregated_df=aggregated_df, median_rank=median_rank, expected_tps=expected_tps
    )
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
    expected_tps: Sequence[str] | None = None,
    mean_representative: params.MeanRepresentative = params.MEAN.NEAREST_LOWER,
    critical_ranking: params.CriticalRanking = params.RANK.REPRESENTATIVE,
) -> None:
    """Save mean-based peak data tables to an Excel file."""
    if selections is not None:
        if selection is not None:
            msg = "Supply selection or selections."
            raise ValueError(msg)
        _save_comparison(
            aggregated_df,
            script_directory,
            timestamp,
            include_pomm,
            selections,
            standard_durations,
            expected_tp_count,
            expected_tps,
        )
        return
    if selection is not None:
        _save_selection(
            aggregated_df,
            script_directory,
            timestamp,
            include_pomm,
            selection,
            standard_durations,
            expected_tp_count,
            expected_tps,
        )
        return
    aep_dur_mean: DataFrame = find_aep_dur_mean(
        aggregated_df=aggregated_df, mean_representative=mean_representative, expected_tps=expected_tps
    )
    aep_mean_max: DataFrame = find_aep_mean_max(
        aep_dur_mean=aep_dur_mean,
        standard_durations=standard_durations,
        expected_tp_count=len(expected_tps) if expected_tps is not None else expected_tp_count,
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
