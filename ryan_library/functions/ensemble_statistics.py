"""Scalar ensemble statistics and optional selection of a real source observation.

Callers own cohort identity, units, clock checks and source order. Indices always
refer to the original input, even after filtering and stable sorting.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from math import fsum, isfinite
from statistics import fmean, median, median_high, median_low
from typing import Literal, get_args

Statistic = Literal[
    "mean",
    "mean_nonzero",
    "median",
    "median_lower",
    "median_upper",
    "weighted_mean",
    "weighted_median",
    "percentile",
]
Representative = Literal[
    "none",
    "nearest",
    "nearest_lower",
    "nearest_upper",
    "at_or_above",
    "at_or_below",
    "lower_middle",
    "upper_middle",
]
Ranking = Literal["statistic", "representative"]


@dataclass(frozen=True, slots=True)
class EnsembleSummary:
    """Calculated scalar, optional source event, and contributing population."""

    statistic: Statistic
    value: float
    representative: Representative
    index: int | None
    selected_value: float | None
    count: int
    excluded: int
    percentile: float | None
    exclude_zeroes: bool
    missing: Literal["reject", "exclude"]
    expected_count: int | None

    def ranking_value(self, basis: Ranking) -> float:
        """Require an explicit basis before comparing duration bins."""
        if basis == "statistic":
            return self.value
        if basis == "representative" and self.selected_value is not None:
            return self.selected_value
        msg = "Ranking requires a valid basis and an adopted event for representative ranking"
        raise ValueError(msg)


def upper_middle_position(row_count: int) -> int:
    """Zero-based upper-middle rank in ascending order."""
    return row_count // 2


def _population(
    values: Sequence[float],
    weights: Sequence[float] | None,
    *,
    exclude_zeroes: bool,
    missing: Literal["reject", "exclude"],
) -> list[int]:
    eligible: list[int] = []
    for index, value in enumerate(values):
        if not isfinite(value):
            if missing == "reject":
                msg = f"Non-finite observation at index {index}"
                raise ValueError(msg)
            continue
        if (exclude_zeroes and value == 0) or (weights is not None and weights[index] == 0):
            continue
        eligible.append(index)
    if not eligible:
        msg = "No contributing observations"
        raise ValueError(msg)
    return sorted(eligible, key=lambda i: values[i])


def _measure(
    ordered: list[float], statistic: Statistic, weights: list[float] | None, percentile: float | None
) -> float:
    if statistic in ("mean", "mean_nonzero"):
        return fmean(ordered)
    if statistic == "median":
        return median(ordered)
    if statistic == "median_lower":
        return median_low(ordered)
    if statistic == "median_upper":
        return median_high(ordered)
    if weights is not None:
        if statistic == "weighted_mean":
            return fmean(ordered, weights)
        # First attained value with at least half the mass. Compare both
        # sides directly so an exact half does not advance to the next peak.
        left, right = 0, len(ordered) - 1
        while left < right:
            mid = (left + right) // 2
            if fsum(weights[: mid + 1]) >= fsum(weights[mid + 1 :]):
                right = mid
            else:
                left = mid + 1
        return ordered[left]
    if percentile is None:
        msg = "A percentile in [0, 100] is required"
        raise ValueError(msg)
    from numpy import percentile as linear_percentile

    return float(linear_percentile(ordered, percentile, method="linear"))


def representative_position(ordered: list[float], target: float, rule: Representative) -> int | None:
    """Select a zero-based position from finite ascending values, keeping the first duplicate for mean rules."""
    if rule == "none":
        return None
    if rule == "upper_middle":
        return upper_middle_position(len(ordered))
    if rule == "lower_middle":
        return (len(ordered) - 1) // 2
    # A rounded mean can fall just outside a constant population.
    target = min(max(target, ordered[0]), ordered[-1])
    if rule == "at_or_above":
        return next(i for i, value in enumerate(ordered) if value >= target)
    if rule == "at_or_below":
        return ordered.index(max(value for value in ordered if value <= target))
    distances = [abs(value - target) for value in ordered]
    minimum = min(distances)
    tied = [i for i, distance in enumerate(distances) if distance == minimum]
    if rule == "nearest" and len(tied) > 1:
        msg = "Multiple nearest observations. Specify a tie policy"
        raise ValueError(msg)
    if rule == "nearest_upper":
        return ordered.index(ordered[tied[-1]])
    return tied[0]


def summarise_ensemble(
    values: Sequence[float],
    *,
    statistic: Statistic,
    representative: Representative = "none",
    weights: Sequence[float] | None = None,
    percentile: float | None = None,
    exclude_zeroes: bool = False,
    missing: Literal["reject", "exclude"] = "reject",
    expected_count: int | None = None,
) -> EnsembleSummary:
    """Summarise one duration, optionally selecting a real event.

    The complete population is checked before filtering. Non-finite values
    require explicit exclusion. Zero weights never contribute. Middle ranks
    count eligible observations, whereas the weighted median uses mass.
    Preorder by TP or source ID for deterministic ties between equal values.
    """
    if statistic not in get_args(Statistic) or representative not in get_args(Representative):
        msg = "Unknown statistic or representative rule"
        raise ValueError(msg)
    if missing not in ("reject", "exclude"):
        msg = "Unknown missing-value policy"
        raise ValueError(msg)
    if expected_count is not None and len(values) != expected_count:
        msg = f"Expected {expected_count} observations, received {len(values)}"
        raise ValueError(msg)
    wants_percentile = statistic == "percentile"
    if wants_percentile != (percentile is not None) or (percentile is not None and not 0 <= percentile <= 100):
        msg = "Supply percentile in [0, 100] only for the percentile statistic"
        raise ValueError(msg)
    if (statistic in ("weighted_mean", "weighted_median")) != (weights is not None):
        msg = "Supply weights only for weighted statistics"
        raise ValueError(msg)
    if weights is not None and (len(weights) != len(values) or any(not isfinite(w) or w < 0 for w in weights)):
        msg = "Expected one finite nonnegative weight per observation"
        raise ValueError(msg)
    drop_zeroes = exclude_zeroes or statistic == "mean_nonzero"
    indices = _population(values, weights, exclude_zeroes=drop_zeroes, missing=missing)
    ordered = [float(values[i]) for i in indices]
    masses = [float(weights[i]) for i in indices] if weights is not None else None
    value = _measure(ordered, statistic, masses, percentile)
    if not isfinite(value):
        msg = "Non-finite ensemble statistic"
        raise ValueError(msg)
    # A rounded mean can be one ulp outside the sample range, e.g. three
    # identical 0.1 values. Every supported measure lies within these bounds.
    value = min(ordered[-1], max(ordered[0], value))
    # The conventional median is exactly halfway between its neighbours.
    # Subtracting a rounded midpoint can spuriously break a tie (e.g. 0.1 and 0.2).
    if statistic == "median" and representative in ("nearest_lower", "nearest_upper"):
        neighbour = median_low(ordered) if representative == "nearest_lower" else median_high(ordered)
        position = ordered.index(neighbour)
    else:
        position = representative_position(ordered, value, representative)
    return EnsembleSummary(
        statistic,
        value,
        representative,
        indices[position] if position is not None else None,
        ordered[position] if position is not None else None,
        len(indices),
        len(values) - len(indices),
        percentile,
        drop_zeroes,
        missing,
        expected_count,
    )
