"""Scalar ensemble statistics and optional selection of a real source observation.

Callers own cohort identity, units, clock checks and source order. Indices always
refer to the original input, even after filtering and stable sorting.
"""

from bisect import bisect_left, bisect_right
from collections.abc import Sequence
from dataclasses import dataclass
from itertools import pairwise
from math import fsum, isfinite, ulp
from statistics import fmean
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
    if any(values[a] > values[b] for a, b in pairwise(eligible)):
        eligible.sort(key=lambda i: values[i])
    return eligible


def _measure(
    ordered: list[float], statistic: Statistic, weights: list[float] | None, percentile: float | None
) -> float:
    if statistic in ("mean", "mean_nonzero"):
        return fmean(ordered)
    # Already sorted. Avoid another sort per requested statistic.
    lower, upper = ordered[(len(ordered) - 1) // 2], ordered[len(ordered) // 2]
    if statistic == "median":
        return lower if lower == upper else (lower + upper) / 2
    if statistic == "median_lower":
        return lower
    if statistic == "median_upper":
        return upper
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
    return _nearest_position(ordered, target, rule)


def _rounded_mean_match(ordered: list[float], index: int, rule: Representative) -> tuple[int, bool]:
    """Resolve a mean that rounded onto one of two very close contributors."""
    target = ordered[index]
    after = bisect_right(ordered, target, lo=index)
    # Only a neighbour within two rounding steps can compete with this hit.
    close_below = index > 0 and target - ordered[index - 1] <= 2 * ulp(target)
    close_above = after < len(ordered) and ordered[after] - target <= 2 * ulp(target)
    if not (close_below or close_above):
        return index, False
    offset = fsum(term for value in ordered for term in (value, -target))
    if not ((offset < 0 and close_below) or (offset > 0 and close_above)):
        return index, False
    neighbour = after if offset > 0 else index - 1
    # Compare twice the displacement with one full step in the same units.
    # Dividing by the population first can round away a half-step.
    displacement = 2 * abs(offset)
    step = len(ordered) * abs(ordered[neighbour] - target)
    tied = displacement == step
    preferred = "nearest_upper" if offset > 0 else "nearest_lower"
    return (neighbour if displacement > step or (tied and rule == preferred) else index), tied


def _nearest_position(
    ordered: list[float], target: float, rule: Representative, *, arithmetic_mean: bool = False
) -> int:
    """Compare only the bracketing responses. Exact matches always outrank neighbours."""
    upper = bisect_left(ordered, target)
    chosen = upper
    tied = False
    if arithmetic_mean and ordered[upper] == target:
        chosen, tied = _rounded_mean_match(ordered, upper, rule)
    elif upper and ordered[upper] != target:
        left = target - ordered[upper - 1]
        right = ordered[upper] - target
        # Near a midpoint, recover the mean residual without subtracting two
        # rounded totals. A step at the target can dwarf a real difference
        # between close responses, so bound the tie test by the gaps alone.
        if arithmetic_mean and abs(left - right) <= 2 * max(ulp(target), ulp(min(left, right))):
            residual = fsum(term for value in ordered for term in (value, -target)) / len(ordered)
            left += residual
            right -= residual
        tied = abs(left - right) <= 2 * ulp(min(left, right))
        if (tied and rule == "nearest_lower") or (not tied and left < right):
            chosen = upper - 1
    first = bisect_left(ordered, ordered[chosen])
    if rule == "nearest" and (tied or (first + 1 < len(ordered) and ordered[first + 1] == ordered[first])):
        msg = "Multiple nearest observations. Specify a tie policy"
        raise ValueError(msg)
    return first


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
    return _summarise_ordered(
        ordered,
        statistic,
        representative,
        indices=indices,
        excluded=len(values) - len(indices),
        masses=masses,
        percentile=percentile,
        drop_zeroes=drop_zeroes,
        missing=missing,
        expected_count=expected_count,
    )


def summarise_ordered_peaks(
    ordered: list[float],
    statistic: Literal["mean", "median", "median_lower", "median_upper"],
    representative: Representative,
) -> EnsembleSummary:
    """Summarise already validated finite peak groups without repeating population preparation."""
    if not ordered:
        msg = "No contributing observations"
        raise ValueError(msg)
    return _summarise_ordered(ordered, statistic, representative)


def _summarise_ordered(
    ordered: list[float],
    statistic: Statistic,
    representative: Representative,
    *,
    indices: Sequence[int] | None = None,
    excluded: int = 0,
    masses: list[float] | None = None,
    percentile: float | None = None,
    drop_zeroes: bool = False,
    missing: Literal["reject", "exclude"] = "reject",
    expected_count: int | None = None,
) -> EnsembleSummary:
    """Apply a resolved policy to nonempty, finite, ascending contributors."""
    value = _measure(ordered, statistic, masses, percentile)
    if not isfinite(value):
        msg = "Non-finite ensemble statistic"
        raise ValueError(msg)
    # A rounded mean can be one ulp outside the sample range, e.g. three
    # identical 0.1 values. Every supported measure lies within these bounds.
    value = min(ordered[-1], max(ordered[0], value))
    # The conventional median is exactly halfway between its neighbours.
    # Subtracting a rounded midpoint can spuriously break a tie (e.g. 0.1 and 0.2).
    if statistic == "median" and representative == "nearest" and len(ordered) % 2 == 0:
        msg = "Multiple nearest observations. Specify a tie policy"
        raise ValueError(msg)
    if statistic == "median" and representative in ("nearest_lower", "nearest_upper"):
        rank = (len(ordered) - 1) // 2 if representative == "nearest_lower" else len(ordered) // 2
        position = bisect_left(ordered, ordered[rank])
    elif statistic in ("mean", "mean_nonzero") and representative in ("nearest", "nearest_lower", "nearest_upper"):
        position = _nearest_position(ordered, value, representative, arithmetic_mean=True)
    else:
        position = representative_position(ordered, value, representative)
    return EnsembleSummary(
        statistic,
        value,
        representative,
        indices[position] if indices is not None and position is not None else position,
        ordered[position] if position is not None else None,
        len(ordered),
        excluded,
        percentile,
        drop_zeroes,
        missing,
        expected_count,
    )
