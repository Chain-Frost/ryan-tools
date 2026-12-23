"""Compute culvert duration statistics, representative events and critical peaks on loaded tables."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from math import isfinite
from typing import Literal, cast

import pandas as pd
from loguru import logger
from pandas.api.types import is_numeric_dtype

from .. import ensemble_settings as params
from ..pandas.median_calc import finite_sorted_rows
from .peak_comparison import PeakSelectionResult, validate_selections
from .peak_membership import attach_tp_coverage, fill_missing_tp_labels, tp_membership, tp_schedule

ADOPTED_SOURCE_COLUMNS: tuple[str, ...] = ("Q", "V", "DS_h", "US_h")
ADOPTED_CONTEXT_COLUMNS: tuple[str, ...] = (
    "tp_text",
    "internalName",
    "file",
    "path",
    "rel_path",
    "directory_path",
    "discharge_file",
    "discharge_path",
)
EXCLUDED_MEAN_NUMERIC_COLUMNS: frozenset[str] = frozenset({"tp_numeric"})


StatisticName = Literal["mean", "median", "statistic"]


def governing_discharge_column(statistic: StatisticName, critical_ranking: params.RANK) -> str:
    if critical_ranking == params.RANK.REPRESENTATIVE:
        return "adopted_Q"
    return f"{statistic}_Q"


def find_culvert_aep_dur_mean(
    aggregated_df: pd.DataFrame,
    *,
    mean_representative: params.MeanRepresentative = params.MEAN.NEAREST_LOWER,
    expected_tps: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Return mean statistics grouped by AEP, Duration, run variant and Culvert.

    Temporal patterns are intentionally collapsed here so each duration row represents
    the mean response across contributing TPs. Also determines "adopted" values: for
    each group, the representative rule selects an actual Q relative to the
    arithmetic mean Q. That run supplies Q, V, DS_h and US_h.
    """
    return find_culvert_aep_dur_statistic(
        aggregated_df=aggregated_df,
        statistic="mean",
        mean_representative=params.MEAN(mean_representative),
        expected_tps=expected_tps,
    )


def find_culvert_aep_dur_median(
    aggregated_df: pd.DataFrame,
    *,
    median_rank: params.MedianRank = params.MIDDLE.UPPER_MIDDLE,
    expected_tps: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Return ranked medians grouped by AEP, duration, run variant and culvert.

    Temporal patterns are intentionally collapsed here so each duration row represents
    the selected middle rank across contributing TPs. The run at that rank
    of Q supplies the adopted Q, V, DS_h and US_h.
    """
    return find_culvert_aep_dur_statistic(
        aggregated_df=aggregated_df,
        statistic="median",
        median_rank=params.MIDDLE(median_rank),
        expected_tps=expected_tps,
    )


def select_culvert_peaks(
    aggregated_df: pd.DataFrame, selection: params.Policy, *, expected_tps: Sequence[str] | None = None
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return per-duration and critical peaks for the same independent choices."""
    result = compare_culvert_peaks(aggregated_df, {"single": selection}, expected_tps=expected_tps)["single"]
    return result.durations, result.critical


def compare_culvert_peaks(
    aggregated_df: pd.DataFrame,
    selections: Mapping[str, params.Policy],
    *,
    expected_tps: Sequence[str] | None = None,
) -> dict[str, PeakSelectionResult]:
    """Run named selections against the same finite and ordered discharge groups."""
    validate_selections(selections)
    tables = _duration_tables(aggregated_df, "statistic", selections, expected_tps)
    results: dict[str, PeakSelectionResult] = {}
    for name, selection in selections.items():
        durations = tables[name]
        critical = find_culvert_aep_statistic_max(durations, "statistic", critical_ranking=selection.critical_ranking)
        results[name] = PeakSelectionResult(selection, durations, critical)
    return results


def find_culvert_aep_dur_statistic(
    aggregated_df: pd.DataFrame,
    statistic: StatisticName,
    *,
    selection: params.Policy | None = None,
    mean_representative: params.MEAN = params.MEAN.NEAREST_LOWER,
    median_rank: params.MIDDLE = params.MIDDLE.UPPER_MIDDLE,
    expected_tps: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Resolve the historic output prefix and defaults before computing each group."""
    if selection is None:
        if statistic == "mean":
            selection = params.Policy(params.STAT.MEAN, params.REP(mean_representative), params.RANK.STATISTIC)
        else:
            method = params.STAT.MEDIAN_LOWER if median_rank == params.MIDDLE.LOWER_MIDDLE else params.STAT.MEDIAN_UPPER
            selection = params.Policy(method, params.REP(median_rank), params.RANK.STATISTIC)
    return _duration_tables(aggregated_df, statistic, {"single": selection}, expected_tps)["single"]


def _group_statistics(
    ordered: pd.DataFrame,
    numeric: list[str],
    measures: list[str],
    statistic: StatisticName,
    selections: Mapping[str, params.Policy],
) -> dict[str, dict[str, object]]:
    """Keep independent field statistics separate from the one row adopted by Q."""
    values: dict[str, list[float]] = {}
    ranges: dict[str, object] = {}
    for column in numeric:
        if column in measures and column != "Q":
            ordered[column] = ordered[column].where(ordered[column].abs().ne(float("inf")))
        samples = [float(x) for x in ordered[column].dropna().tolist() if isfinite(x)]
        if column != "Q":
            samples.sort()
        values[column] = samples
        if column in measures:
            ranges[f"min_{column}"] = samples[0] if samples else pd.NA
            ranges[f"max_{column}"] = samples[-1] if samples else pd.NA

    rows: dict[str, dict[str, object]] = {}
    fields = [*measures, *(field for field in ADOPTED_CONTEXT_COLUMNS if field in ordered)]
    for name, selection in selections.items():
        row = ranges.copy()
        adopted = None
        for column, samples in values.items():
            result = selection.summarise_ordered(samples) if samples else None
            row[f"{statistic}_{column}"] = result.value if result else pd.NA
            if column == "Q" and result is not None and result.index is not None:
                adopted = ordered.iloc[result.index]
        for field in fields:
            row[f"adopted_{field}"] = adopted[field] if adopted is not None else pd.NA
        if statistic == "statistic":
            row["ranking_value"] = row[governing_discharge_column(statistic, selection.critical_ranking)]
        rows[name] = row
    return rows


def _duration_tables(
    aggregated_df: pd.DataFrame,
    statistic: StatisticName,
    selections: Mapping[str, params.Policy],
    expected_tps: Sequence[str] | None,
) -> dict[str, pd.DataFrame]:
    plan = tp_schedule(expected_tps)
    group_columns = _group_columns(df=aggregated_df, include_duration=True)
    if aggregated_df.empty or not group_columns or "Q" not in aggregated_df.columns:
        if not aggregated_df.empty:
            logger.warning("Culvert TP statistics require a channel identity and discharge Q.")
        return {name: pd.DataFrame() for name in selections}

    numeric = [
        col
        for col in aggregated_df.columns
        if col == "Q"
        or (
            col not in EXCLUDED_MEAN_NUMERIC_COLUMNS
            and col not in group_columns
            and is_numeric_dtype(aggregated_df[col])
        )
    ]
    measures = [column for column in ADOPTED_SOURCE_COLUMNS if column in aggregated_df.columns]
    rows: dict[str, list[dict[str, object]]] = {name: [] for name in selections}
    rejected = 0
    for key, group in aggregated_df.groupby(group_columns, observed=True):
        ordered = finite_sorted_rows(group, "Q")
        fill_missing_tp_labels(ordered)
        unusable = len(group) - len(ordered)
        rejected += unusable
        common = group_key_values(group_columns, key)
        common.update(tp_membership(group, plan))
        common.update(
            count=len(ordered),
            count_unusable=unusable,
            tp_population_status="UNUSABLE" if ordered.empty else ("PARTIAL" if unusable else "OK"),
        )
        for name, summary in _group_statistics(ordered, numeric, measures, statistic, selections).items():
            rows[name].append({**common, **summary})
    if rejected:
        logger.warning("Excluded {} missing/nonfinite Q observations from culvert {} statistics.", rejected, statistic)

    tables: dict[str, pd.DataFrame] = {}
    for name, records in rows.items():
        frame = pd.DataFrame(records)
        if not frame.empty:
            for field in ("count", "count_total", "count_unusable"):
                frame[field] = frame[field].astype("Int64")
            columns = _ordered_columns(
                df=frame,
                lead=group_columns,
                secondary=["count", "count_total", "count_unusable", "tp_population_status"],
                value_prefixes=(f"{statistic}_", "adopted_", "min_", "max_"),
            )
            frame = frame.loc[:, columns]
        tables[name] = frame
    return tables


def find_culvert_aep_mean_max(
    aep_dur_mean: pd.DataFrame, *, critical_ranking: params.CriticalRanking = params.RANK.STATISTIC
) -> pd.DataFrame:
    """Return the duration row with the highest calculated or adopted Q in each group."""
    return find_culvert_aep_statistic_max(
        aep_dur_stat=aep_dur_mean, statistic="mean", critical_ranking=params.RANK(critical_ranking)
    )


def find_culvert_aep_median_max(aep_dur_median: pd.DataFrame) -> pd.DataFrame:
    """Return the duration row containing the highest median discharge for each AEP/culvert group.

    This finds the "Critical Duration" based on the median-across-TP results calculated previously.
    """
    return find_culvert_aep_statistic_max(aep_dur_stat=aep_dur_median, statistic="median")


def find_culvert_aep_statistic_max(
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
    if preferred_metric_column(aep_dur_stat=aep_dur_stat, statistic=statistic) != f"{statistic}_Q":
        logger.warning("No discharge Q statistic found for culvert {}-max calculation.", statistic)
        return pd.DataFrame()

    metric_column = governing_discharge_column(statistic, critical_ranking)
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
    result = attach_tp_coverage(df, result, group_columns).sort_values(group_columns, ignore_index=True)

    ordered_columns: list[str] = _ordered_columns(
        df=result,
        lead=_group_columns(df=result, include_duration=True),
        secondary=["count", bin_column],
        value_prefixes=(f"{statistic}_", "adopted_", "min_", "max_"),
    )
    return result.loc[:, ordered_columns]


def group_key_values(group_columns: list[str], key: object) -> dict[str, object]:
    """Return grouping column values for a pandas groupby key."""
    if isinstance(key, tuple):
        key_values: tuple[object, ...] = cast("tuple[object, ...]", key)
        return dict(zip(group_columns, key_values, strict=False))
    return {group_columns[0]: key}


def preferred_metric_column(aep_dur_stat: pd.DataFrame, statistic: StatisticName) -> str | None:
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
