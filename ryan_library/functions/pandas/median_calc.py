# ryan_library\functions\pandas\median_calc.py
"""Utilities for summarising grouped statistics for POMM and closure reports."""

__lazy_modules__ = ["pandas"]

from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal, TypedDict

import pandas as pd
from pandas import DataFrame

from .. import ensemble_settings as params
from .. import ensemble_statistics


class MedianStatistics(TypedDict, total=False):
    """Known fields emitted by the median-statistics workflow."""

    mean_including_zeroes: float
    mean_excluding_zeroes: float
    median_duration: object
    median_TP: object
    mean_Duration: object
    mean_TP: object
    mean_PeakFlow: float
    low: float
    high: float
    count_TP: int
    median: float
    count_TP_aep: int
    count_duration: int
    count_unusable_TP: int
    count_unusable_TP_aep: int
    count_duration_unusable: int
    tp_population_status: str
    median_internalName: object
    mean_internalName: object
    median_file: object
    mean_file: object
    median_path: object
    mean_path: object
    median_rel_path: object
    mean_rel_path: object
    median_directory_path: object
    mean_directory_path: object


def upper_middle_position(row_count: int) -> int:
    """Preserve the original pandas helper and its keyword argument."""
    return ensemble_statistics.upper_middle_position(row_count)


def middle_position(row_count: int, median_rank: params.MedianRank = params.MIDDLE.UPPER_MIDDLE) -> int:
    """Return the selected ascending rank for a nonempty population."""
    return (
        upper_middle_position(row_count)
        if params.MIDDLE(median_rank) == params.MIDDLE.UPPER_MIDDLE
        else (row_count - 1) // 2
    )


def nearest_mean_position(
    series: pd.Series,
    *,
    mean: float | None = None,
    mean_representative: params.MeanRepresentative = params.MEAN.NEAREST_LOWER,
) -> int:
    """Use the scalar selection policy unless the caller supplies its own target."""
    values = series.tolist()
    rule = params.MEAN(mean_representative)
    if mean is None:
        position = ensemble_statistics.summarise_ensemble(values, statistic="mean", representative=rule.value).index
    else:
        position = ensemble_statistics.representative_position(values, mean, rule.value)
    if position is None:
        msg = "A mean representative must select an observation"
        raise ValueError(msg)
    return position


def finite_sorted_rows(group: DataFrame, value_column: str) -> DataFrame:
    """Return finite observations in stable statistic/TP/source order.

    Non-numeric, missing and infinite values do not represent usable hydraulic
    observations. Zero is a valid observation. Break ties by TP and source
    identifiers, including paths when filenames alone cannot distinguish sources.
    """
    if value_column not in group.columns:
        return group.iloc[:0].copy()

    values = pd.to_numeric(arg=group[value_column], errors="coerce")
    finite = values.notna() & values.abs().ne(float("inf"))
    if not bool(finite.any()):
        return group.iloc[:0].copy()

    valid = group.loc[finite].copy()
    valid[value_column] = values.loc[finite]
    sort_columns = [value_column]
    temporary_columns: list[str] = []
    for candidate in (
        "tp_numeric",
        "tp_text",
        "internalName",
        "file",
        "discharge_path",
        "discharge_file",
        "path",
        "rel_path",
        "directory_path",
    ):
        if candidate not in valid.columns or candidate == value_column:
            continue
        temporary = f"_finite_sort_{len(temporary_columns)}"
        if candidate == "tp_numeric":
            valid[temporary] = pd.to_numeric(arg=valid[candidate], errors="coerce").fillna(float("inf"))
        else:
            valid[temporary] = valid[candidate].astype("string").fillna("")
        temporary_columns.append(temporary)
        sort_columns.append(temporary)

    return valid.sort_values(by=sort_columns, kind="stable").drop(columns=temporary_columns)


def upper_middle_row(group: DataFrame, value_column: str) -> pd.Series:
    """Choose the upper-middle actual finite observation, including stable ties."""
    ordered = finite_sorted_rows(group=group, value_column=value_column)
    if ordered.empty:
        msg = f"No finite values exist for {value_column!r}."
        raise ValueError(msg)
    return ordered.iloc[upper_middle_position(row_count=len(ordered))]


def upper_middle_value(group: DataFrame, value_column: str) -> object:
    """Return the upper-middle finite value, or NA without a finite population."""
    return middle_value(group, value_column)


def middle_value(
    group: DataFrame, value_column: str, median_rank: params.MedianRank = params.MIDDLE.UPPER_MIDDLE
) -> object:
    """Return the chosen finite middle member or NA for no usable values."""
    median_rank = params.MIDDLE(median_rank)
    ordered = finite_sorted_rows(group=group, value_column=value_column)
    if ordered.empty:
        return pd.NA
    return ordered[value_column].iloc[middle_position(len(ordered), median_rank)]


def summarise_duration_statistics(
    durgrp: DataFrame,
    stat_col: str,
    tp_col: str,
    dur_col: str,
    *,
    mean_representative: params.MeanRepresentative = params.MEAN.NEAREST_LOWER,
    median_rank: params.MedianRank = params.MIDDLE.UPPER_MIDDLE,
    tp_value: Callable[[pd.Series], object] | None = None,
) -> MedianStatistics:
    """Calculate finite-member TP statistics and coherent selected-event metadata."""
    mean_representative = params.MEAN(mean_representative)
    median_rank = params.MIDDLE(median_rank)
    observed_count = len(durgrp)
    ensemblestat = finite_sorted_rows(group=durgrp, value_column=stat_col)
    contributing_count = len(ensemblestat)
    unusable_count = observed_count - contributing_count
    status = "UNUSABLE" if contributing_count == 0 else ("PARTIAL" if unusable_count else "OK")

    if ensemblestat.empty:
        return {
            "mean_including_zeroes": float("nan"),
            "mean_excluding_zeroes": float("nan"),
            "mean_Duration": pd.NA,
            "mean_TP": pd.NA,
            "mean_PeakFlow": float("nan"),
            "median_duration": pd.NA,
            "median_TP": pd.NA,
            "median": float("nan"),
            "low": float("nan"),
            "high": float("nan"),
            "count_TP": 0,
            "count_unusable_TP": unusable_count,
            "tp_population_status": status,
        }

    # Stable TP/source keys resolve duplicate observed flows.
    stat_series = ensemblestat[stat_col]
    values = stat_series.tolist()
    mean = ensemble_statistics.summarise_ensemble(values, statistic="mean", representative=mean_representative.value)
    mean_including_zeroes = mean.value
    mean_excluding_zeroes = (
        ensemble_statistics.summarise_ensemble(values, statistic="mean_nonzero").value if any(values) else float("nan")
    )
    if mean.index is None:
        msg = "A mean representative must select an observation"
        raise ValueError(msg)
    mean_row = ensemblestat.iloc[mean.index]
    median_row = ensemblestat.iloc[middle_position(contributing_count, median_rank)]

    stats: MedianStatistics = {
        "mean_including_zeroes": mean_including_zeroes,
        "mean_excluding_zeroes": mean_excluding_zeroes,
        "mean_Duration": mean_row[dur_col],
        "mean_TP": mean_row[tp_col] if tp_value is None else tp_value(mean_row),
        "mean_PeakFlow": float(mean_row[stat_col]),
        "median_duration": median_row[dur_col],
        "median_TP": median_row[tp_col] if tp_value is None else tp_value(median_row),
        "median": float(median_row[stat_col]),
        "low": float(stat_series.iloc[0]),
        "high": float(stat_series.iloc[-1]),
        "count_TP": contributing_count,
        "count_unusable_TP": unusable_count,
        "tp_population_status": status,
    }
    if "internalName" in ensemblestat.columns:
        stats["median_internalName"] = median_row["internalName"]
        stats["mean_internalName"] = mean_row["internalName"]
    if "file" in ensemblestat.columns:
        stats["median_file"] = median_row["file"]
        stats["mean_file"] = mean_row["file"]
    if "path" in ensemblestat.columns:
        stats["median_path"] = median_row["path"]
        stats["mean_path"] = mean_row["path"]
    if "rel_path" in ensemblestat.columns:
        stats["median_rel_path"] = median_row["rel_path"]
        stats["mean_rel_path"] = mean_row["rel_path"]
    if "directory_path" in ensemblestat.columns:
        stats["median_directory_path"] = median_row["directory_path"]
        stats["mean_directory_path"] = mean_row["directory_path"]
    return stats


def calculate_median_statistics(
    thinned_df: pd.DataFrame,
    stat_col: str,
    tp_col: str,
    dur_col: str,
    *,
    median_rank: params.MedianRank = params.MIDDLE.UPPER_MIDDLE,
) -> tuple[MedianStatistics, list[MedianStatistics]]:
    """Return per-duration stats and the record with the largest median.
    The logic is based on the ``stats`` function in ``TUFLOW_2023_max_med_from POMM_v9.py``.
    For each duration group the DataFrame is sorted by ``statcol``. The median
    value is selected, along with the associated temporal pattern. The group with
    the highest median is returned separately.

    Parameters
    ----------
    thinned_df:
        Data for a single AEP across multiple temporal patterns and durations.
    statcol:
        Column containing the numeric statistic to rank by (e.g. ``"AbsMax"``).
    tpcol:
        Column holding the temporal pattern identifier.
    durcol:
        Column holding the duration identifier.

    Returns:
    -------
    tuple[dict[str, Any], list[dict[str, Any]]]
        A tuple containing the stats for the duration with the largest median and
        a list of stats for each duration group.
    """
    max_stats_dict: MedianStatistics = {}
    bin_stats_list: list[MedianStatistics] = []
    median_rank = params.MIDDLE(median_rank)
    tracking_median: float = float("-inf")
    count_TP_aep = 0
    unusable_TP_aep = 0
    duration_bins = 0
    unusable_bins = 0

    for _, durgrp in thinned_df.groupby(by=dur_col):
        stats_dict: MedianStatistics = summarise_duration_statistics(
            durgrp=durgrp, stat_col=stat_col, tp_col=tp_col, dur_col=dur_col, median_rank=median_rank
        )

        median_value: float | None = stats_dict.get("median")
        if median_value is not None and median_value > tracking_median:
            max_stats_dict = stats_dict.copy()
            tracking_median = median_value
        elif not max_stats_dict:
            # Retain the first unusable bin's metadata if every bin lacks
            # finite observations. A later valid bin still supersedes it.
            max_stats_dict = stats_dict.copy()

        bin_stats_list.append(stats_dict)
        count_TP_aep += stats_dict.get("count_TP", 0)
        unusable_TP_aep += stats_dict.get("count_unusable_TP", 0)
        if stats_dict.get("count_TP", 0):
            duration_bins += 1
        else:
            unusable_bins += 1

    max_stats_dict["count_TP_aep"] = count_TP_aep
    max_stats_dict["count_unusable_TP_aep"] = unusable_TP_aep
    max_stats_dict["count_duration"] = duration_bins
    max_stats_dict["count_duration_unusable"] = unusable_bins
    # Global ranges use the same finite TP population as every duration bin.
    # The global range needs values only, not another sorted copy of every
    # event and its provenance. Include finite rows with missing duration,
    # as the original whole-frame range did.
    if stat_col in thinned_df.columns:
        numeric = pd.to_numeric(thinned_df[stat_col], errors="coerce")
        all_valid = numeric[numeric.notna() & numeric.abs().ne(float("inf"))]
    else:
        all_valid = pd.Series(dtype="float64")
    if not all_valid.empty:
        max_stats_dict["low"] = float(all_valid.min())
        max_stats_dict["high"] = float(all_valid.max())
    elif "median" not in max_stats_dict:
        max_stats_dict["median"] = float("nan")
    return max_stats_dict, bin_stats_list


def median_calc(
    thinned_df: pd.DataFrame, statcol: str, tpcol: str, durcol: str
) -> tuple[MedianStatistics, list[MedianStatistics]]:
    """Compatibility wrapper retaining the legacy public function name."""
    return calculate_median_statistics(thinned_df=thinned_df, stat_col=statcol, tp_col=tpcol, dur_col=durcol)


# Backwards compatibility for older imports
median_stats = calculate_median_statistics


def closure_policy(
    median_rank: params.MedianRank | None = None,
    *,
    statistic: params.Statistic | None = None,
    representative: params.Representative | None = None,
    critical_ranking: params.CriticalRanking | None = None,
) -> params.Policy:
    """Map the sampled closure legacy middle rank to independent selection settings."""
    lower = median_rank is not None and params.MIDDLE(median_rank) == params.MIDDLE.LOWER_MIDDLE
    return params.policy(
        statistic,
        representative,
        critical_ranking,
        default_statistic=params.STAT.MEDIAN_LOWER if lower else params.STAT.MEDIAN_UPPER,
        default_representative=params.REP.LOWER_MIDDLE if lower else params.REP.UPPER_MIDDLE,
    )


@dataclass(frozen=True, slots=True)
class ClosureGroup:
    """Critical sampled-closure result with its observed population counts."""

    central_value: float
    duration: object
    representative_tp: object
    representative_value: float | None
    ranking_value: float | None
    low: float
    high: float
    average: float
    contributing: int
    unusable: int
    durations: int
    unusable_durations: int


_CLOSURE_VALUE = "Duration_Exceeding"


def _closure_bin(
    members: DataFrame, policy: params.Policy
) -> tuple[DataFrame, ensemble_statistics.EnsembleSummary | None]:
    ordered = finite_sorted_rows(members, _CLOSURE_VALUE)
    return ordered, None if ordered.empty else policy.summarise(ordered[_CLOSURE_VALUE].tolist())


def summarise_closure_group(group: DataFrame, *, policy: params.Policy) -> ClosureGroup:
    """Summarise finite closure hours and the representative of the governing storm duration."""
    best_rank = float("-inf")
    central = average = float("nan")
    winner: object = pd.NA
    tp: object = pd.NA
    tp_value: float | None = None
    contributing = unusable = durations = unusable_durations = 0
    for duration, members in group.groupby("Duration"):
        ordered, summary = _closure_bin(members, policy)
        if summary is None:
            unusable += len(members)
            unusable_durations += 1
            continue
        contributing += summary.count
        unusable += len(members) - summary.count
        durations += 1
        rank = summary.ranking_value(policy.critical_ranking.value)
        if rank > best_rank:
            best_rank = rank
            central = summary.value
            average = float(ordered[_CLOSURE_VALUE].mean())
            winner = duration
            tp = pd.NA if summary.index is None else ordered["TP"].iloc[summary.index]
            tp_value = summary.selected_value

    # Whole-group bounds include finite observations with a missing storm duration.
    values = pd.to_numeric(group[_CLOSURE_VALUE], errors="coerce")
    finite = values[values.notna() & values.abs().ne(float("inf"))]
    return ClosureGroup(
        central,
        winner,
        tp,
        tp_value,
        best_rank if durations else None,
        float(finite.min()) if not finite.empty else float("nan"),
        float(finite.max()) if not finite.empty else float("nan"),
        average,
        contributing,
        unusable,
        durations,
        unusable_durations,
    )


def _review_closure_group(group: DataFrame, policy: params.Policy) -> DataFrame:
    """Use the production statistic and ranking with a unique source-row index."""
    review = DataFrame(index=group.index)
    review["selection_status"] = "missing duration"
    review["duration_representative"] = False
    review["critical_duration_tie"] = False
    review["selected_event"] = False
    review["representative_tie"] = False
    best_rank = float("-inf")
    governing_rows: list[pd.Index] = []
    selected_events: list[int] = []
    for _, members in group.groupby("Duration"):
        review.loc[members.index, "selection_status"] = "unusable statistic"
        ordered, summary = _closure_bin(members, policy)
        if summary is None:
            continue
        review.loc[ordered.index, "selection_status"] = "included"
        chosen = None if summary.index is None else int(ordered.index[summary.index])
        if chosen is not None and summary.selected_value is not None:
            review.loc[chosen, "duration_representative"] = True
            tied = ordered.index[ordered[_CLOSURE_VALUE].eq(summary.selected_value)]
            if len(tied) > 1:
                review.loc[tied, "representative_tie"] = True
        rank = summary.ranking_value(policy.critical_ranking.value)
        if rank > best_rank:
            best_rank = rank
            governing_rows.clear()
            selected_events = [] if chosen is None else [chosen]
        if rank == best_rank:
            governing_rows.append(ordered.index if chosen is None else pd.Index([chosen]))
    if len(governing_rows) > 1:
        for indices in governing_rows:
            review.loc[indices, "critical_duration_tie"] = True
    review.loc[selected_events, "selected_event"] = True
    return review


def review_closure_events(
    observations: DataFrame,
    *,
    model: Literal["RORB", "TUFLOW"],
    median_rank: params.MedianRank | None = None,
    statistic: params.Statistic | None = None,
    representative: params.Representative | None = None,
    critical_ranking: params.CriticalRanking | None = None,
) -> DataFrame:
    """Explain the existing critical closure-duration selection, preserving original event rows.

    Parameters
    ----------
    observations : DataFrame
        The unsummarised closure records. Include out_path, Location, ThresholdFlow,
        AEP, Duration, TP and Duration_Exceeding in hours. TUFLOW groups also
        distinguish trim_runcode when present. Keep the original event identifiers.
    model : {"RORB", "TUFLOW"}
        Use the corresponding grouping, missing-key and temporal-pattern tie rules.

    Returns
    -------
    DataFrame
        Original order, index and fields plus selection_status, duration_representative,
        representative_tie, critical_duration_tie and selected_event. The representative
        defaults to the upper-middle finite member. A tied critical value keeps the first
        duration in sorted order. When no representative is selected, critical-duration ties
        are marked on all contributing rows of the tied durations.

    Raises
    ------
    ValueError
        Unsupported model, missing required fields, duplicate or reserved columns.

    Examples
    --------
    >>> frame = pd.DataFrame({"out_path":["A"], "Location":["01"], "ThresholdFlow":[1],
    ... "AEP":["1%"], "Duration":[60], "TP":["01"], "Duration_Exceeding":[0.0]})
    >>> review_closure_events(frame, model="TUFLOW")["selected_event"].tolist()
    [True]
    """
    policy = closure_policy(
        median_rank, statistic=statistic, representative=representative, critical_ranking=critical_ranking
    )
    if model not in ("RORB", "TUFLOW"):
        msg = "Choose RORB or TUFLOW"
        raise ValueError(msg)
    keys = ["out_path", "Location", "ThresholdFlow", "AEP"]
    fields = [
        "selection_status",
        "duration_representative",
        "representative_tie",
        "critical_duration_tie",
        "selected_event",
    ]
    needed = {*keys, "TP", "Duration", "Duration_Exceeding"}
    if (
        not observations.columns.is_unique
        or not needed.issubset(observations.columns)
        or set(fields).intersection(observations.columns)
    ):
        msg = "Expected unique closure event fields without existing selection columns"
        raise ValueError(msg)
    source = observations.reset_index(drop=True)
    if model == "TUFLOW":
        if "trim_runcode" in source.columns:
            keys.insert(1, "trim_runcode")
        source = source.assign(tp_text=source["TP"].astype("string"))
    groups = source.groupby(keys, sort=False, dropna=model == "RORB", observed=True)
    parts = [_review_closure_group(group, policy) for _, group in groups]
    flags = pd.concat(parts) if parts else DataFrame(columns=fields)
    result = observations.copy()
    result["selection_status"] = (
        flags["selection_status"].reindex(source.index, fill_value="missing group key").to_numpy()
    )
    for field in fields[1:]:
        result[field] = flags[field].reindex(source.index, fill_value=False).to_numpy(dtype=bool)
    return result
