"""Calculate POMM peaks and temporal-pattern coverage from loaded result tables.

The observation unit is an input event row, with ``AbsMax`` already computed
by the source processor. The routines group by exact annual exceedance
probability (AEP), duration, model location, result type and scenario labels.
They do not align time series or coordinates, convert units, or change level
datums. Provide internally consistent units, locations and vertical datums
within each group. Durations are storm lengths, expressed in minutes for
coverage diagnostics. Peak statistics retain the input quantity's units,
for example cubic metres per second for discharge.

For native POMM, ``AbsMax`` considers the reported maximum and minimum.
For reporting-location RLL_Qmx, it is the magnitude of the reported signed
discharge maximum only. A larger negative extremum cannot be recovered from
RLL_Qmx. Grouping by ``Type`` keeps native ``Flow`` separate from RLL ``Q``.

References
----------
.. [1] Ryan Tools TUFLOW scripts guide, "POMM peak wrapper migration".
   https://github.com/Chain-Frost/ryan-tools/blob/main/ryan-scripts/TUFLOW-python/README.md#pomm-peak-wrapper-migration
"""

# pyright: reportUnknownMemberType=false, reportUnknownArgumentType=false, reportUnknownVariableType=false
from __future__ import annotations

__lazy_modules__: list[str] = ["pandas"]

from collections.abc import Mapping, Sequence
from math import isfinite
from typing import Any

import pandas as pd
from loguru import logger
from pandas import DataFrame, Series

from ...classes.tuflow_string_classes import TuflowStringParser
from .. import ensemble_settings as params
from ..pandas.median_calc import (
    finite_sorted_rows,
    middle_position,
    nearest_mean_position,
    summarise_duration_statistics,
)
from .peak_comparison import PeakSelectionResult, validate_selections
from .peak_membership import (
    attach_tp_coverage,
    fill_missing_tp_labels,
    tp_duration_warnings,
    tp_identity,
    tp_membership,
    tp_row_identity,
    tp_schedule,
)

_SOURCE_PATH_COLUMNS = ("file", "path", "rel_path", "directory_path")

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


def _record_tp_plan(table: DataFrame, plan: frozenset[str] | None) -> None:
    """Retain the reviewed identities when a duration table is passed to a later summary."""
    if plan is not None:
        table.attrs["expected_tp_count"] = len(plan)
        table.attrs["expected_tps"] = ", ".join(sorted(plan))


def _coverage_settings(
    standard_durations: Sequence[int], expected_tp_count: int, plan: str | None
) -> tuple[list[int], dict[str, str]]:
    """Use the same recorded assumptions even if no duration has a usable peak."""
    if type(expected_tp_count) is not int or expected_tp_count < 1:
        msg = "expected_tp_count must be a positive integer, for example 10."
        raise ValueError(msg)
    if not standard_durations or any(type(value) is not int or value <= 0 for value in standard_durations):
        msg = "standard_durations must contain positive integer minutes, for example (30, 60, 90)."
        raise ValueError(msg)
    standards = sorted(set(standard_durations))
    settings = {
        "Expected storms per duration": str(expected_tp_count),
        "Standard duration schedule (minutes)": ", ".join(map(str, standards)),
        "Duration coverage rule": "Check missing standard durations strictly between each group's sampled bounds.",
    }
    if plan is not None:
        settings["Expected temporal patterns"] = plan
    return standards, settings


def _mean_coverage_findings(  # noqa: C901 - preserve the existing grouped calculation
    duration_rows: DataFrame,
    peak_rows: DataFrame,
    standards: Sequence[int],
    expected_tp_count: int,
) -> DataFrame:
    """Attach coverage findings using every duration in the same report group."""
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
        bad_bins.extend(tp_duration_warnings(group))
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


def find_aep_dur_max(aggregated_df: DataFrame, *, expected_tps: Sequence[str] | None = None) -> DataFrame:
    """Select the largest finite observed peak within each duration group.

    Parameters
    ----------
    aggregated_df : pandas.DataFrame
        Event rows with ``AbsMax``, ``aep_text``, ``duration_text``, ``Location``,
        ``Type`` and ``trim_runcode``. Optional TP and source fields identify events.
    expected_tps : sequence of str or None, optional
        Reviewed temporal-pattern (TP) identifiers used to check the observed
        membership of each duration. With None, no identities are assumed.

    Returns
    -------
    pandas.DataFrame
        One source row per group with a finite maximum, in input units, plus
        contributing-event and coverage counts. Returns an empty frame if
        required columns are absent or no eligible peak exists.

    Raises
    ------
    ValueError
        If the expected TP list is empty or contains blank or duplicate identities.

    Notes
    -----
    Zero is a usable observation. Missing, non-numeric and infinite values
    are excluded from peak selection. Equal peaks use stable TP and source
    order when these fields are available. All-invalid durations emit no
    peak row, but contribute to the unusable counts for their AEP group.
    """
    plan = tp_schedule(expected_tps)
    groups = ["aep_text", "duration_text", "Location", "Type", "trim_runcode"]
    aep_groups = ["aep_text", "Location", "Type", "trim_runcode"]
    try:
        df = aggregated_df.copy().reset_index(drop=True)
        numeric = pd.to_numeric(arg=df["AbsMax"], errors="coerce")
        valid_mask = numeric.notna() & numeric.abs().ne(float("inf"))
        valid = df.loc[valid_mask].copy()
        if valid.empty:
            logger.warning("No finite POMM observations found for duration peak selection.")
            return DataFrame()
        observed_counts = DataFrame(
            [
                {**dict(zip(groups, key, strict=True)), **tp_membership(group, plan)}
                for key, group in df.groupby(groups, observed=True)
            ]
        )
        valid["AbsMax"] = numeric.loc[valid_mask]
        valid = finite_sorted_rows(group=valid, value_column="AbsMax")
        valid_counts = valid.groupby(by=groups, observed=True).size().rename("count_TP").reset_index()
        idx: Series = valid.groupby(by=groups, observed=True)["AbsMax"].idxmax()
        selected = valid.loc[idx].reset_index(drop=True)
        fill_missing_tp_labels(selected)
        selected = selected.merge(right=valid_counts, on=groups, how="left")
        selected = selected.merge(right=observed_counts, on=groups, how="left")
        selected["count_unusable_TP"] = selected["count_total"] - selected["count_TP"]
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
            observed_counts.groupby(by=aep_groups, observed=True)["count_total"]
            .sum()
            .rename("_observed_TP_aep")
            .reset_index()
        )
        selected = selected.merge(right=observed_aep, on=aep_groups, how="left")
        # Includes all-invalid duration bins which have no selected peak row.
        selected["count_unusable_TP_aep"] = (selected["_observed_TP_aep"] - selected["count_TP_aep"]).astype("Int64")
        selected = selected.drop(columns=["_observed_durations", "_observed_TP_aep"])
        selected = attach_tp_coverage(observed_counts, selected, aep_groups)
        if bool((~valid_mask).any()):
            logger.warning("Discarded {} unusable POMM peak records.", int((~valid_mask).sum()))
        return selected
    except KeyError as exc:
        logger.error("Missing expected columns for AEP-duration POMM maxima: {}", exc)
        return DataFrame()


def find_aep_max(aep_dur_max: DataFrame) -> DataFrame:
    """Select the duration with the largest finite event peak within each AEP group.

    Parameters
    ----------
    aep_dur_max : pandas.DataFrame
        Output of `find_aep_dur_max` with peak values in ``AbsMax`` and group keys
        ``aep_text``, ``Location``, ``Type`` and ``trim_runcode``. For older tables
        without duration counts, supply ``duration_text`` to derive them.

    Returns
    -------
    pandas.DataFrame
        Governing source rows with peaks in input units, retaining event counts
        and attaching TP coverage. Returns an empty frame when required group
        columns are absent or no finite peak is available.

    Notes
    -----
    Selection compares available durations only. Equal peaks use stable TP
    and source order when those fields are present. A missing aggregate event
    count is computed from ``count_TP`` when available, otherwise it is unknown.
    """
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
        result = attach_tp_coverage(df, valid.loc[idx].reset_index(drop=True), groups)
        logger.info("Selected AEP maxima while retaining contributing event counts.")
        return result
    except KeyError as exc:
        logger.error("Missing expected columns for AEP POMM maxima: {}", exc)
        return DataFrame()


def find_aep_dur_median(  # noqa: C901 - preserve the existing grouped calculation
    aggregated_df: DataFrame,
    *,
    median_rank: params.MedianRank = params.MIDDLE.UPPER_MIDDLE,
    mean_representative: params.MeanRepresentative = params.MEAN.NEAREST_LOWER,
    expected_tps: Sequence[str] | None = None,
) -> DataFrame:
    """Summarize finite event peaks and select observed representatives by duration.

    Parameters
    ----------
    aggregated_df : pandas.DataFrame
        Event rows with the same values and grouping keys as `find_aep_dur_max`.
        TP, run and source fields identify representative events when available.
    median_rank : {"upper_middle", "lower_middle"}, optional
        Rank among ascending finite peaks. For ten observations the default
        takes the sixth, and lower-middle takes the fifth.
    mean_representative : {"nearest_lower", "nearest_upper", "at_or_below", "at_or_above"}, optional
        Choose the observed peak nearest the inclusive mean, resolving equal
        distances downward or upward, or constrain selection to the given side.
    expected_tps : sequence of str or None, optional
        Reviewed TP identifiers for membership checks. None leaves expected
        identities unspecified.

    Returns
    -------
    pandas.DataFrame
        One row per AEP, duration, location, type and scenario. Values in
        ``MedianAbsMax``, ``mean_PeakFlow``, the arithmetic means and the low/high
        bounds retain input units. TP, duration and available source metadata
        identify the events selected for the median and mean separately.
        Missing required columns yield an empty frame.

    Raises
    ------
    ValueError
        If a selection rule is unsupported or the expected TP list is invalid.

    Notes
    -----
    The inclusive arithmetic mean is the sum of the finite peaks divided by
    their count. The exclusive mean uses only finite nonzero peaks and is
    missing when that subset is empty. Missing, non-numeric and infinite
    values are unusable. All-invalid bins retain counts and missing statistics.
    Duplicate TP rows can contribute separately and are surfaced by the
    membership checks. The median is an observed rank, and equal values are
    ordered using available TP and source identifiers.
    """
    plan = tp_schedule(expected_tps)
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
                tp_value=tp_row_identity,
            )
            row: dict[str, Any] = {
                "aep_text": grp["aep_text"].iloc[0],
                "duration_text": grp["duration_text"].iloc[0],
                "Location": grp["Location"].iloc[0],
                "Type": grp["Type"].iloc[0],
                "trim_runcode": grp["trim_runcode"].iloc[0],
            }
            row.update(stats_dict)
            row.update(tp_membership(grp, plan))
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
            for field in _SOURCE_PATH_COLUMNS:
                if f"median_{field}" in row:
                    row[field] = row.pop(f"median_{field}")
            row["MedianAbsMax"] = row.pop("median")
            rows.append(row)
        median_df = DataFrame(rows)
        if not median_df.empty:
            # Normalise TP / duration text so the "mean storm equals median storm" flag is stable.
            for column in ("median_TP", "mean_TP"):
                if column in median_df.columns:
                    median_df[column] = median_df[column].map(tp_identity).astype("string")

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
            _record_tp_plan(median_df, plan)
        logger.info("Created 'aep_dur_median' DataFrame with median records for each AEP-Duration group.")
    except KeyError as e:
        logger.error("Missing expected columns for 'aep_dur_median' grouping: {}", e)
        median_df = DataFrame()
    return median_df


def find_aep_median_max(aep_dur_median: DataFrame) -> DataFrame:  # noqa: C901 - preserve the existing grouped calculation
    """Select the governing duration by its largest finite median event peak.

    Parameters
    ----------
    aep_dur_median : pandas.DataFrame
        Duration results from `find_aep_dur_median`, grouped by ``aep_text``,
        ``Location``, ``Type`` and ``trim_runcode``. Keep a unique row index
        when supplying mean statistics and their representative metadata.

    Returns
    -------
    pandas.DataFrame
        One row per group with a finite governing ``MedianAbsMax`` in input
        units, retaining source and TP coverage. Returns an empty frame for
        missing required columns or if there are no eligible median peaks.

    Notes
    -----
    Tied durations retain their input order. If finite ``mean_PeakFlow``
    values are available, mean columns are selected independently using
    the largest representative peak. The mean and median source events
    can therefore come from different durations.
    """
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
        # Match explicit policies on tied critical scores, retaining duration order.
        values = pd.to_numeric(df["MedianAbsMax"], errors="coerce")
        valid = df.loc[values.notna() & values.abs().ne(float("inf"))].copy()
        valid["MedianAbsMax"] = values.loc[valid.index]
        if valid.empty:
            return DataFrame()
        idx: Series = valid.groupby(by=group_cols, observed=True)["MedianAbsMax"].idxmax()
        aep_med_max = attach_tp_coverage(df, valid.loc[idx].reset_index(drop=True), group_cols)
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
                for field in ("internalName", *_SOURCE_PATH_COLUMNS):
                    if f"mean_{field}" in aep_dur_median.columns:
                        merge_columns.append(f"mean_{field}")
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
    aggregated_df: DataFrame,
    *,
    mean_representative: params.MeanRepresentative = params.MEAN.NEAREST_LOWER,
    expected_tps: Sequence[str] | None = None,
) -> DataFrame:
    """Summarize arithmetic means and representative events by duration.

    Parameters
    ----------
    aggregated_df : pandas.DataFrame
        Event rows with ``AbsMax``, ``aep_text``, ``duration_text``, ``Location``,
        ``Type`` and ``trim_runcode``. Optional TP and source fields identify
        representatives.
    mean_representative : {"nearest_lower", "nearest_upper", "at_or_below", "at_or_above"}, optional
        Select the nearest observed peak to the inclusive mean, with a lower
        or upper tie preference, or restrict selection to the given side.
    expected_tps : sequence of str or None, optional
        Reviewed TP identifiers for membership checks. None leaves expected
        identities unspecified.

    Returns
    -------
    pandas.DataFrame
        Duration-level means, observed representative peaks and coverage. All
        peak and mean values retain input units. When available, the unprefixed
        run name and source paths identify the selected mean event. Missing
        required columns yield an empty frame.

    Raises
    ------
    ValueError
        If the representative rule is unsupported or the expected TP list is invalid.

    Notes
    -----
    The inclusive and exclusive means follow `find_aep_dur_median`. The
    representative is selected against the inclusive mean. Coverage counts
    describe the supplied event rows, including unusable observations.

    Examples
    --------
    A 60-minute discharge group contains a physical zero and a missing result.
    The zero contributes to the inclusive mean, while the missing row counts
    only as unusable. The two equally close peaks bracket 4, so the default
    representative takes the lower one.

    >>> events = pd.DataFrame(
    ...     {
    ...         "aep_text": "01p",
    ...         "duration_text": "0060m",
    ...         "Location": "Outlet",
    ...         "Type": "Flow",
    ...         "trim_runcode": "Scenario",
    ...         "tp_text": ["TP01", "TP02", "TP03"],
    ...         "AbsMax": [0.0, 8.0, None],
    ...     }
    ... )
    >>> row = find_aep_dur_mean(events).iloc[0]
    >>> float(row["mean_including_zeroes"]), float(row["mean_excluding_zeroes"])
    (4.0, 8.0)
    >>> int(row["count_TP"]), int(row["count_unusable_TP"]), row["mean_TP"]
    (2, 1, 'TP01')
    """
    aep_dur_median: DataFrame = find_aep_dur_median(
        aggregated_df=aggregated_df, mean_representative=mean_representative, expected_tps=expected_tps
    )
    if aep_dur_median.empty:
        return aep_dur_median

    for field in ("internalName", *_SOURCE_PATH_COLUMNS):
        if f"mean_{field}" in aep_dur_median.columns:
            aep_dur_median[field] = aep_dur_median.pop(f"mean_{field}")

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


def mean_ranking_column(critical_ranking: params.CriticalRanking) -> str:
    """Identify the metric used to rank durations in the legacy mean workflow.

    Parameters
    ----------
    critical_ranking : {"statistic", "representative"}
        Rank durations by the arithmetic mean or by the adopted event peak.

    Returns
    -------
    str
        ``mean_including_zeroes`` for statistic ranking or ``mean_PeakFlow``
        for representative ranking.

    Raises
    ------
    ValueError
        If the ranking mode is unsupported.
    """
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
    """Select the critical duration by the configured ranking metric.

    Parameters
    ----------
    aep_dur_mean : pandas.DataFrame
        Duration rows from `find_aep_dur_mean` or `selection_rows`, with a unique
        index, AEP, location, type and scenario grouping keys, and the ranking
        column. Include duration labels and counts for the coverage checks.
    standard_durations : sequence of int, optional
        Expected duration schedule in positive integer minutes. Defaults to
        the ARR Storm Generator sequence.
    expected_tp_count : int, optional
        Positive expected count of sampled events per duration. An integer
        ``expected_tp_count`` from the input frame attributes takes precedence.
    use_selection : bool, optional
        Rank by the input ``ranking_value`` column when True.
    critical_ranking : {"statistic", "representative"}, optional
        Rank by the inclusive mean or adopted mean-event peak when
        ``use_selection`` is False.

    Returns
    -------
    pandas.DataFrame
        One critical row per AEP, location, type and scenario, with ranking
        values in input units and duration and TP coverage diagnostics. Missing
        required columns or no finite ranking values yield an empty frame.
        Coverage settings are recorded in the frame attributes.

    Raises
    ------
    ValueError
        If the duration schedule, effective expected count or applicable
        ranking rule is invalid.

    Notes
    -----
    The greatest finite ranking value governs, with ties resolved by input
    row order. Missing standard durations are reported strictly inside the
    sampled duration bounds. Coverage checks compare sampled TP rows, including
    unusable hydraulic observations, against the expected count. They describe
    the coverage of supplied inputs and do not establish model validity.

    References
    ----------
    .. [1] ARR Storm Generator, "Editing the Properties of ARR Storms".
       https://help-innovyze.atlassian.net/wiki/spaces/arr2016/pages/14614606/Editing+the+Properties+of+ARR+Storms
    """
    planned_count = aep_dur_mean.attrs.get("expected_tp_count")
    if type(planned_count) is int:
        expected_tp_count = planned_count
    standards, settings = _coverage_settings(
        standard_durations, expected_tp_count, aep_dur_mean.attrs.get("expected_tps")
    )
    no_peak = DataFrame()
    no_peak.attrs["coverage_settings"] = settings
    ranking_column = "ranking_value" if use_selection else mean_ranking_column(critical_ranking)
    group_cols: list[str] = ["aep_text", "Location", "Type", "trim_runcode"]
    try:
        df: DataFrame = aep_dur_mean.copy()
        if ranking_column not in df.columns:
            logger.error("'{}' column not present for mean analysis. Returning empty DataFrame.", ranking_column)
            return no_peak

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
            return no_peak

        idx: Series = valid_df.groupby(by=group_cols, observed=True)["_mean_ranking_numeric"].idxmax()
        aep_mean_max: DataFrame = df.loc[idx].drop(
            columns=["_mean_ranking_numeric", "_count_numeric", "_valid_duration"]
        )
        aep_mean_max = aep_mean_max.reset_index(drop=True)

        if not aep_mean_max.empty:
            aep_mean_max = attach_tp_coverage(df, aep_mean_max, group_cols)
            aep_mean_max = _mean_coverage_findings(df, aep_mean_max, standards, expected_tp_count)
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
        return no_peak
    aep_mean_max.attrs["coverage_settings"] = settings
    return aep_mean_max


def _selection_tables(
    aggregated_df: DataFrame, selections: Mapping[str, params.Policy], expected_tps: Sequence[str] | None
) -> dict[str, DataFrame]:
    """Prepare each duration once, discarding the source group after its final selection."""
    plan = tp_schedule(expected_tps)
    rows: dict[str, list[dict[str, Any]]] = {name: [] for name in selections}
    keys = ["aep_text", "duration_text", "Location", "Type", "trim_runcode"]
    if aggregated_df.empty:
        return {name: DataFrame() for name in selections}
    source_columns = ("internalName", "file", *(field for field in _SOURCE_PATH_COLUMNS[1:] if field in aggregated_df))
    for _, group in aggregated_df.groupby(keys, observed=True):
        ordered = finite_sorted_rows(group, "AbsMax")
        values = [float(value) for value in ordered["AbsMax"]] if not ordered.empty else []
        common = {key: group[key].iloc[0] for key in keys}
        common.update(tp_membership(group, plan))
        common.update(
            count_TP=len(ordered),
            count_unusable_TP=len(group) - len(ordered),
            tp_population_status="UNUSABLE" if ordered.empty else ("OK" if len(group) == len(ordered) else "PARTIAL"),
            statistic_value=None,
            representative_value=None,
            ranking_value=None,
            representative_TP=None,
        )
        common.update(dict.fromkeys(source_columns))
        for name, selection in selections.items():
            row = common.copy()
            if values:
                result = selection.summarise_ordered(values)
                row.update(
                    statistic_value=result.value,
                    representative_value=result.selected_value,
                    ranking_value=result.ranking_value(selection.critical_ranking.value),
                )
                if result.index is not None:
                    event = ordered.iloc[result.index]
                    row["representative_TP"] = tp_row_identity(event)
                    row.update({field: event.get(field) for field in source_columns})
            rows[name].append(row)
    tables = {name: DataFrame(items) for name, items in rows.items()}
    for table in tables.values():
        _record_tp_plan(table, plan)
    return tables


def selection_rows(
    aggregated_df: DataFrame, selection: params.Policy, *, expected_tps: Sequence[str] | None = None
) -> DataFrame:
    """Apply one peak-selection policy within each duration group.

    Parameters
    ----------
    aggregated_df : pandas.DataFrame
        Event rows with the ``AbsMax`` values and grouping keys required by
        `find_aep_dur_max`, and any available TP and source metadata.
    selection : Policy
        Statistic, representative-event rule and critical-ranking rule.
    expected_tps : sequence of str or None, optional
        Reviewed TP identifiers for membership checks. None leaves expected
        identities unspecified.

    Returns
    -------
    pandas.DataFrame
        Duration rows with ``statistic_value``, ``representative_value`` and
        ``ranking_value`` in input units, plus coverage and source metadata.
        With no usable observations in a duration, the values and selected
        event are missing. Empty input yields an empty frame.

    Raises
    ------
    ValueError
        If the expected TP list is invalid.
    KeyError
        If nonempty input is missing a required grouping column.

    Notes
    -----
    The policy receives only finite peak values, including zero. Available
    TP and source identifiers order equal values. Source metadata is available
    only if the policy identifies a representative event.
    """
    return _selection_tables(aggregated_df, {"single": selection}, expected_tps)["single"]


def select_pomm_peaks(
    aggregated_df: DataFrame,
    selection: params.Policy,
    *,
    standard_durations: Sequence[int] = STANDARD_DURATIONS_MINUTES,
    expected_tp_count: int = 10,
    expected_tps: Sequence[str] | None = None,
) -> PeakSelectionResult:
    """Calculate duration statistics and critical rows for one policy.

    Parameters
    ----------
    aggregated_df : pandas.DataFrame
        Event rows accepted by `selection_rows`.
    selection : Policy
        Statistic, representative-event rule and critical-ranking rule.
    standard_durations : sequence of int, optional
        Expected duration schedule in positive integer minutes for coverage.
    expected_tp_count : int, optional
        Positive expected count of sampled events per duration, defaulting to 10.
    expected_tps : sequence of str or None, optional
        Reviewed TP schedule. When supplied, its length overrides the expected
        count for coverage.

    Returns
    -------
    PeakSelectionResult
        The policy and its duration and critical rows, with peak values in
        input units. See `selection_rows` and `find_aep_mean_max` for the
        respective output and coverage rules.

    Raises
    ------
    ValueError
        If the policy or TP schedule is invalid, or the duration coverage
        settings are invalid when applied.
    KeyError
        If nonempty input is missing a required grouping column.
    """
    return compare_pomm_peaks(
        aggregated_df,
        {"single": selection},
        standard_durations=standard_durations,
        expected_tp_count=expected_tp_count,
        expected_tps=expected_tps,
    )["single"]


def compare_pomm_peaks(
    aggregated_df: DataFrame,
    selections: Mapping[str, params.Policy],
    *,
    standard_durations: Sequence[int] = STANDARD_DURATIONS_MINUTES,
    expected_tp_count: int = 10,
    expected_tps: Sequence[str] | None = None,
) -> dict[str, PeakSelectionResult]:
    """Compare peak-selection policies on the same event populations.

    Parameters
    ----------
    aggregated_df : pandas.DataFrame
        Event rows accepted by `selection_rows`.
    selections : mapping of str to Policy
        At least one named policy. Names must be unique ignoring case, nonblank
        and free of surrounding whitespace.
    standard_durations : sequence of int, optional
        Expected duration schedule in positive integer minutes for coverage.
    expected_tp_count : int, optional
        Positive expected count of sampled events per duration, defaulting to 10.
    expected_tps : sequence of str or None, optional
        Reviewed TP schedule. When supplied, its length overrides the expected
        count for coverage.

    Returns
    -------
    dict of str to PeakSelectionResult
        Results keyed by input policy name. Each includes duration statistics
        and critical rows in input units. Empty event input yields empty
        duration and critical tables for every policy.

    Raises
    ------
    ValueError
        If the named policies or TP schedule are invalid, or the duration
        coverage settings are invalid when applied.
    KeyError
        If nonempty input is missing a required grouping column.

    Notes
    -----
    All policies receive the same finite observations per duration group.
    The calculated statistic, adopted observed peak and critical-duration
    ranking may differ under each policy.
    """
    validate_selections(selections)
    tables = _selection_tables(aggregated_df, selections, expected_tps)
    results: dict[str, PeakSelectionResult] = {}
    for name, durations in tables.items():
        critical = (
            find_aep_mean_max(
                durations,
                standard_durations=standard_durations,
                expected_tp_count=len(expected_tps) if expected_tps is not None else expected_tp_count,
                use_selection=True,
            )
            if not durations.empty
            else DataFrame()
        )
        results[name] = PeakSelectionResult(selections[name], durations, critical)
    return results
