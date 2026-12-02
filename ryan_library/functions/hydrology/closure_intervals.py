"""Hydrology-independent closure intervals on an observed time axis (hours).

Equality is open. Linear interpolation is applied only between adjacent valid
samples; previous-sample hold is a distinct method. No extrapolation beyond the
observation window is made. Censored endpoints are bounds, not observed crossings.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from math import fsum, isfinite
from typing import Literal

IntervalMethod = Literal["linear", "previous"]


@dataclass(frozen=True)
class ClosureInterval:
    """One observed closure period; endpoint flags indicate unknown actual crossings."""

    start_hours: float
    end_hours: float
    start_censored: bool
    end_censored: bool

    @property
    def duration_hours(self) -> float:
        return self.end_hours - self.start_hours


@dataclass(frozen=True)
class ClosureResult:
    """Observed-window statistics; censored durations are lower bounds."""

    observation_start_hours: float
    observation_end_hours: float
    method: IntervalMethod
    max_gap_hours: float | None
    intervals: tuple[ClosureInterval, ...]

    @property
    def total_hours(self) -> float:
        return fsum(interval.duration_hours for interval in self.intervals)

    @property
    def longest_hours(self) -> float:
        return max((interval.duration_hours for interval in self.intervals), default=0.0)

    @property
    def closure_count(self) -> int:
        return len(self.intervals)

    @property
    def first_closure_hours(self) -> float | None:
        if not self.intervals or self.intervals[0].start_censored:
            return None
        return self.intervals[0].start_hours

    @property
    def final_reopening_hours(self) -> float | None:
        if not self.intervals or self.intervals[-1].end_censored:
            return None
        return self.intervals[-1].end_hours

    @property
    def censored(self) -> bool:
        return any(interval.start_censored or interval.end_censored for interval in self.intervals)


def validate_time_axis(times_hours: Sequence[float], *, max_gap_hours: float | None) -> None:
    """Reject invalid, duplicate, reversed or declared-unsupported time gaps.

    An explicit None accepts all adjacent finite gaps as observed support; it
    does not establish that an expected sample was not omitted. Supply the
    maximum supported spacing when expected cadence is known.
    """
    if max_gap_hours is not None and (not isfinite(max_gap_hours) or max_gap_hours <= 0):
        msg = "Maximum supported gap must be finite and positive"
        raise ValueError(msg)
    if len(times_hours) == 0 or not all(isfinite(time) for time in times_hours):
        msg = "Time axis must be nonempty and finite"
        raise ValueError(msg)
    if not isfinite(times_hours[-1] - times_hours[0]):
        msg = "Observation span must be finite"
        raise ValueError(msg)
    for left, right in zip(times_hours, times_hours[1:]):
        gap = right - left
        if not isfinite(gap) or gap <= 0:
            msg = "Time axis must be strictly increasing with finite gaps"
            raise ValueError(msg)
        if max_gap_hours is not None and gap > max_gap_hours:
            msg = f"Unsupported observation gap: {gap} hours exceeds {max_gap_hours}"
            raise ValueError(msg)


def _crossing(
    left_time: float, right_time: float, left_value: float, right_value: float, threshold: float
) -> float:
    # Scale only if subtraction would overflow. Threshold is bracketed.
    left_distance = abs(left_value - threshold)
    right_distance = abs(right_value - threshold)
    if not isfinite(left_distance + right_distance):
        scale = max(abs(left_value), abs(right_value), abs(threshold))
        left_distance = abs(left_value / scale - threshold / scale)
        right_distance = abs(right_value / scale - threshold / scale)
    fraction = left_distance / (left_distance + right_distance)
    return left_time + fraction * (right_time - left_time)


def calculate_closure_intervals(
    times_hours: Sequence[float],
    values: Sequence[float],
    threshold: float,
    *,
    max_gap_hours: float | None,
    method: IntervalMethod = "linear",
) -> ClosureResult:
    """Calculate contiguous strict exceedances; times and durations are hours.

    Previous-sample hold assigns each sample state to the following segment.
    Linear mode reconstructs threshold crossings between adjacent values.
    A singleton is a valid zero-length observation, not a positive duration.
    Exact equality is open, including isolated equality between two closures.
    """
    validate_time_axis(times_hours, max_gap_hours=max_gap_hours)
    if len(values) != len(times_hours) or not all(isfinite(value) for value in values):
        msg = "Hydraulic values must be finite and match the time axis"
        raise ValueError(msg)
    if not isfinite(threshold) or method not in ("linear", "previous"):
        msg = "Invalid threshold or interval method"
        raise ValueError(msg)

    def boundary(index: int) -> float:
        if method == "previous":
            return times_hours[index]
        return _crossing(
            times_hours[index - 1], times_hours[index], values[index - 1], values[index], threshold
        )

    intervals: list[ClosureInterval] = []
    start: int | None = None
    for index, value in enumerate(values):
        if value > threshold:
            if start is None:
                start = index
        elif start is not None:
            intervals.append(
                ClosureInterval(
                    times_hours[0] if start == 0 else boundary(start), boundary(index), start == 0, False
                )
            )
            start = None
    if start is not None:
        intervals.append(
            ClosureInterval(
                times_hours[0] if start == 0 else boundary(start), times_hours[-1], start == 0, True
            )
        )
    return ClosureResult(times_hours[0], times_hours[-1], method, max_gap_hours, tuple(intervals))


def calculate_state_intervals(
    times_hours: Sequence[float], closed: Sequence[bool], *, max_gap_hours: float | None
) -> ClosureResult:
    """Use explicit sampled trafficability state without inventing a crossing."""
    if not all(isinstance(state, bool) for state in closed):
        msg = "Closure states must be booleans"
        raise ValueError(msg)
    return calculate_closure_intervals(
        times_hours, [float(state) for state in closed], 0.5, max_gap_hours=max_gap_hours, method="previous"
    )


def sampled_exceedance_hours(values: Sequence[float], threshold: float, timestep_hours: float) -> float:
    """Legacy sample-count metric, not an observed-window interval duration.

    Caller supplies the legacy timestep. Closed endpoint samples count in full,
    so the result can exceed the observation span. Invalid data are rejected.
    """
    if not isfinite(timestep_hours) or timestep_hours <= 0:
        msg = "Sampled exceedance requires a positive finite timestep"
        raise ValueError(msg)
    if not isfinite(threshold) or len(values) == 0 or not all(isfinite(value) for value in values):
        msg = "Sampled exceedance requires a finite threshold and nonempty finite values"
        raise ValueError(msg)
    duration = sum(value > threshold for value in values) * timestep_hours
    if not isfinite(duration):
        msg = "Sampled exceedance duration must be finite"
        raise ValueError(msg)
    return duration
