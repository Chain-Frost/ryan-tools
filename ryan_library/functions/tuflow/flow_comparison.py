"""Experimental signed hydrograph and revision checks for explicitly matched PO records."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from itertools import combinations, pairwise
from math import fsum, isfinite

from ..hydrology.closure_intervals import validate_time_axis
from .flood_wave import POWaveMeasurement, WaveReview, unique_peak_time


@dataclass(frozen=True, slots=True)
class RevisionChange:
    """Revised minus baseline in source units and model hours. Unknown timings stay absent."""

    station: str
    peak_change: float | None
    arrival_shift_h: float | None
    peak_shift_h: float | None
    final_fall_shift_h: float | None
    duration_change_h: float | None
    issues: tuple[str, ...]


def _delta(before: float | None, after: float | None) -> float | None:
    if before is None or after is None:
        return None
    return _finite(after - before)


def _finite(value: float) -> float:
    if not isfinite(value):
        msg = "Nonfinite hydraulic result"
        raise ValueError(msg)
    return value


def compare_wave_reviews(baseline: WaveReview, revised: WaveReview) -> list[RevisionChange]:
    """Compare exact labels. Supply the same event, clock, window, units, threshold and datum."""
    left, right = ({s.name: s for s in report.stations} for report in (baseline, revised))
    changes: list[RevisionChange] = []
    for name in sorted(left.keys() | right.keys()):
        issues: list[str] = []
        for label, records in (("baseline", left), ("revised", right)):
            if name not in records:
                issues.append(f"{label}: missing")
            elif records[name].wave is None:
                issues.append(f"{label}: {records[name].error or 'invalid'}")
        a = left[name].wave if name in left else None
        b = right[name].wave if name in right else None
        if a is None or b is None:
            changes.append(RevisionChange(name, None, None, None, None, None, tuple(issues)))
            continue
        for label, wave in (("baseline", a), ("revised", b)):
            issues.extend(f"{label}: {warning}" for warning in wave.warnings)
        changes.append(
            RevisionChange(
                name,
                _delta(a.peak, b.peak),
                _delta(a.arrival_h, b.arrival_h),
                _delta(unique_peak_time(a), unique_peak_time(b)),
                _delta(a.final_fall_h, b.final_fall_h),
                _delta(a.duration_h, b.duration_h),
                tuple(issues),
            )
        )
    return changes


@dataclass(frozen=True, slots=True)
class Discharge:
    """Signed peak and integrated flow over the observed window only, in SI units."""

    peak_m3s: float
    net_m3: float
    forward_m3: float
    last_m3s: float
    end_above_limit: bool
    peak_at_end: bool


def _forward_average(a: float, b: float) -> float:
    """Integrate just the positive part of a linear segment, splitting at zero."""
    high, low = max(a, b), min(a, b)
    if high <= 0:
        return 0.0
    if low >= 0:
        return high / 2 + low / 2
    scale = max(high, -low)
    return high / 2 * ((high / scale) / (high / scale - low / scale))


def discharge_summary(data: POWaveMeasurement, *, max_gap_h: float, end_limit_m3s: float) -> dict[str, Discharge]:
    """Summarise selected SI flow records. End limit applies to absolute terminal flow, including reverse flow."""
    if data.measurement.strip().casefold() not in {"flow", "q"}:
        msg = "Select Flow or Q in cubic metres per second"
        raise ValueError(msg)
    _limit(end_limit_m3s)
    validate_time_axis(data.hours, max_gap_hours=max_gap_h)
    if len(data.hours) < 2 or not data.records:
        msg = "Need discharge records and at least two samples"
        raise ValueError(msg)
    seconds = [_finite(3600 * (b - a)) for a, b in pairwise(data.hours)]
    results: dict[str, Discharge] = {}
    for name, q in data.records.items():
        if len(q) != len(data.hours) or not all(map(isfinite, q)):
            msg = f"Incomplete flow at {name!r}"
            raise ValueError(msg)
        net = fsum((a / 2 + b / 2) * dt for (a, b), dt in zip(pairwise(q), seconds, strict=True))
        forward = fsum(_forward_average(a, b) * dt for (a, b), dt in zip(pairwise(q), seconds, strict=True))
        peak = max(q)
        results[name] = Discharge(
            peak, _finite(net), _finite(forward), q[-1], abs(q[-1]) > end_limit_m3s, q[-1] == peak
        )
    return results


def _limit(value: float) -> None:
    if not isfinite(value) or value < 0:
        msg = "Supply finite nonnegative review limits"
        raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class ReachChange:
    upstream: str
    downstream: str
    delta_peak_m3s: float
    delta_net_m3: float
    peak_flag: bool
    volume_flag: bool


def reach_changes(
    flows: Mapping[str, Discharge], pairs: Sequence[tuple[str, str]], *, peak_limit_m3s: float, volume_limit_m3: float
) -> list[ReachChange]:
    """Downstream minus upstream for declared pairs. Differences can include storage and lateral inflows."""
    _limit(peak_limit_m3s)
    _limit(volume_limit_m3)
    results: list[ReachChange] = []
    for upstream, downstream in pairs:
        if upstream == downstream or upstream not in flows or downstream not in flows:
            msg = f"Expected two distinct known stations: {upstream!r}, {downstream!r}"
            raise ValueError(msg)
        a, b = flows[upstream], flows[downstream]
        peak = _finite(b.peak_m3s - a.peak_m3s)
        volume = _finite(b.net_m3 - a.net_m3)
        results.append(
            ReachChange(upstream, downstream, peak, volume, abs(peak) > peak_limit_m3s, abs(volume) > volume_limit_m3)
        )
    return results


@dataclass(frozen=True, slots=True)
class PathChange:
    newly_active: tuple[str, ...]
    no_longer_active: tuple[str, ...]
    baseline_leaders: tuple[str, ...]
    revised_leaders: tuple[str, ...]


def compare_paths(
    baseline: Mapping[str, Discharge], revised: Mapping[str, Discharge], *, active_above_m3: float
) -> PathChange:
    """Compare forward volumes on consistently oriented, non-overlapping branches over matching windows."""
    _limit(active_above_m3)
    if not baseline or baseline.keys() != revised.keys():
        msg = "Require identical nonempty path sets"
        raise ValueError(msg)

    def active(flows: Mapping[str, Discharge]) -> tuple[set[str], tuple[str, ...]]:
        volumes = {name: s.forward_m3 for name, s in flows.items() if _finite(s.forward_m3) > active_above_m3}
        largest = max(volumes.values(), default=0.0)
        return set(volumes), tuple(sorted(k for k, v in volumes.items() if v == largest))

    first, a = active(baseline)
    second, b = active(revised)
    return PathChange(tuple(sorted(second - first)), tuple(sorted(first - second)), a, b)


def similar_stations(data: POWaveMeasurement, *, absolute_tolerance: float, max_gap_h: float) -> list[tuple[str, str]]:
    """Return pairs within tolerance at every common timestamp. Exclude flat traces with no event response."""
    _limit(absolute_tolerance)
    validate_time_axis(data.hours, max_gap_hours=max_gap_h)
    if len(data.hours) < 2:
        msg = "At least two observations required"
        raise ValueError(msg)
    names: list[str] = []
    for name, values in data.records.items():
        if len(values) != len(data.hours) or not all(map(isfinite, values)):
            msg = f"Incomplete data at {name!r}"
            raise ValueError(msg)
        if max(values) - min(values) > absolute_tolerance:
            names.append(name)
    return [
        (a, b)
        for a, b in combinations(sorted(names), 2)
        if all(abs(x - y) <= absolute_tolerance for x, y in zip(data.records[a], data.records[b], strict=True))
    ]


@dataclass(frozen=True, slots=True)
class PatternChange:
    first_leaders: tuple[str, ...]
    second_leaders: tuple[str, ...]
    reversed_pairs: int
    comparable_pairs: int
    discordance: float | None


def pattern_disagreement(
    first: Mapping[str, float], second: Mapping[str, float], *, expected: Sequence[str]
) -> PatternChange:
    """Count strict ordering reversals of paired temporal-pattern peaks. Ties do not vote."""
    keys = set(expected)
    if (
        len(keys) < 2
        or len(keys) != len(expected)
        or keys != set(first)
        or keys != set(second)
        or any(not k.strip() for k in keys)
    ):
        msg = "Require two complete populations with the same unique pattern identifiers"
        raise ValueError(msg)

    def leaders(peaks: Mapping[str, float]) -> tuple[str, ...]:
        largest = max(_finite(v) for v in peaks.values())
        return tuple(sorted(k for k, v in peaks.items() if v == largest))

    a, b = leaders(first), leaders(second)
    compared = opposite = 0
    for i, j in combinations(keys, 2):
        if first[i] != first[j] and second[i] != second[j]:
            compared += 1
            opposite += int((first[i] > first[j]) != (second[i] > second[j]))
    return PatternChange(a, b, opposite, compared, opposite / compared if compared else None)
