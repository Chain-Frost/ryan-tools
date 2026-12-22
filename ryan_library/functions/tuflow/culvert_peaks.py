"""Compute culvert duration statistics, representative events and critical peaks on loaded tables."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Literal, cast

import pandas as pd
from loguru import logger
from pandas.api.types import is_numeric_dtype

from .. import ensemble_settings as params
from ..pandas.median_calc import finite_sorted_rows, middle_position, middle_value, nearest_mean_position
from .peak_comparison import PeakSelectionResult, validate_selections

ADOPTED_SOURCE_COLUMNS: tuple[str, ...] = ("Q", "V", "DS_h", "US_h")
ADOPTED_CONTEXT_COLUMNS: tuple[str, ...] = ("tp_text", "internalName")
EXCLUDED_MEAN_NUMERIC_COLUMNS: frozenset[str] = frozenset({"tp_numeric"})


StatisticName = Literal["mean", "median", "statistic"]


def governing_discharge_column(statistic: StatisticName, critical_ranking: params.RANK) -> str:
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
    return find_culvert_aep_dur_statistic(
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
    return find_culvert_aep_dur_statistic(
        aggregated_df=aggregated_df, statistic="median", median_rank=params.MIDDLE(median_rank)
    )


def select_culvert_peaks(aggregated_df: pd.DataFrame, selection: params.Policy) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return per-duration and critical peaks for the same independent choices."""
    bins = find_culvert_aep_dur_statistic(aggregated_df, "statistic", selection=selection)
    return bins, find_culvert_aep_statistic_max(bins, "statistic", critical_ranking=selection.critical_ranking)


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


def find_culvert_aep_dur_statistic(  # noqa: C901 - keep grouping and adopted-row provenance together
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
            statistic_entry: dict[str, object] = group_key_values(group_columns=group_columns, key=key)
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
            adopted_entry: dict[str, object] = group_key_values(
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
        merged["ranking_value"] = merged[governing_discharge_column(statistic, selection.critical_ranking)]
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
    result = result.sort_values(group_columns, ignore_index=True)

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
