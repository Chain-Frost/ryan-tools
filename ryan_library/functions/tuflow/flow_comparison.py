"""Screen explicitly matched TUFLOW plot output (PO) records and model revisions.

The caller establishes station identity, observation windows, sign conventions
and, for level measurements, the vertical datum. Matching labels alone cannot
establish spatial equivalence.

References
----------
.. [1] TUFLOW Classic/HPC User Manual, "Outputs", plot output (PO).
   https://docs.tuflow.com/classic-hpc/manual/2026.3/09-Outputs.html
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from itertools import combinations, pairwise
from math import fsum, isfinite

from ..hydrology.closure_intervals import validate_time_axis
from .flood_wave import POWaveMeasurement, WaveReview, unique_peak_time


@dataclass(frozen=True, slots=True)
class RevisionChange:
    """Store differences for one exact station label.

    Attributes
    ----------
    station : str
        Station label from either review.
    peak_change : float or None
        Revised minus baseline signed maximum, in the shared source unit.
    arrival_shift_h, peak_shift_h, final_fall_shift_h : float or None
        Revised minus baseline threshold arrival, unique interior peak and final
        threshold fall times, respectively, in model hours. Positive means later.
    duration_change_h : float or None
        Change in total duration strictly above the threshold within the
        observation window, in hours. Censored portions outside the window are
        excluded.
    issues : tuple of str
        Side-qualified missing or invalid station diagnostics, or wave warnings.
    """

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
    """Compare model revisions by exact PO station label.

    Parameters
    ----------
    baseline, revised : WaveReview
        Station reviews for the same event, locations, model clock and observed
        window. Use the same measurement units, sign convention, threshold and,
        for levels, vertical datum. Interior sample times may differ.

    Returns
    -------
    list of RevisionChange
        One entry per distinct label across the two reviews, sorted by label.
        A missing or invalid wave makes all differences for that label unknown.
        For valid waves, each unavailable time makes its corresponding shift
        unknown. Tied and boundary peaks have no comparable peak time.

    Raises
    ------
    ValueError
        If a computed difference is nonfinite.

    Notes
    -----
    The calculation subtracts summaries, without resampling or checking their
    source metadata. Positive timing shifts indicate later events in the revision.
    """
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
    """Store signed flow statistics over the observed window.

    Attributes
    ----------
    peak_m3s : float
        Largest signed sample in m³/s, which can be negative.
    net_m3 : float
        Signed integral in m³, with reverse flow reducing the total.
    forward_m3 : float
        Integral of the positive part of the hydrograph in m³.
    last_m3s : float
        Signed discharge at the final observation, in m³/s.
    end_above_limit : bool
        Whether the absolute final discharge strictly exceeds the end limit.
    peak_at_end : bool
        Whether the final sample equals the maximum, including tied maxima.
    """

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
    """Integrate signed TUFLOW PO discharge over the observed window.

    Parameters
    ----------
    data : POWaveMeasurement
        A ``Flow`` or ``Q`` measurement with signed samples in m³/s and at
        least two finite, strictly increasing model hours. Each station must
        supply one finite value per timestamp. The name is checked ignoring
        case and surrounding whitespace. Supply SI values directly.
    max_gap_h : float
        Maximum supported spacing between observations, in hours. Supply a
        finite positive value. The time-axis check allows minor rounding error.
    end_limit_m3s : float
        Finite nonnegative threshold in m³/s for the absolute final sample,
        including reverse flow. Equality leaves the end flag clear.

    Returns
    -------
    dict of str to Discharge
        Signed sample maximum, net and forward volumes, signed final flow and
        end flags for each supplied station label, in input order.

    Raises
    ------
    ValueError
        For an unsupported measurement, invalid limits or time axis, absent
        records, incomplete or nonfinite samples, or a nonfinite time step or
        integral.
    OverflowError
        If volume summation overflows.

    Notes
    -----
    With sample discharge ``q[i]`` and model time ``t[i]`` in hours, the
    net volume is the sum of ``(q[i] + q[i+1]) / 2 * 3600 * (t[i+1] - t[i])``.
    This trapezoid rule assumes linear discharge between successive samples.
    Forward volume integrates only the positive part of each segment, using
    its zero crossing when the sign reverses. The integration uses actual
    sample intervals and ends at the final observation. Missing samples
    invalidate the calculation, while observed zeroes contribute normally.
    A low final flow describes the recorded endpoint only.

    Examples
    --------
    >>> from pathlib import Path
    >>> data = POWaveMeasurement(Path("example_PO.csv"), "Flow", (0.0, 1.0), {"A": (0.0, 2.0)}, None)
    >>> discharge_summary(data, max_gap_h=1, end_limit_m3s=2)["A"].net_m3
    3600.0
    >>> incomplete = POWaveMeasurement(data.source, data.measurement, data.hours, {"A": (0.0, float("nan"))}, None)
    >>> discharge_summary(incomplete, max_gap_h=1, end_limit_m3s=2)
    Traceback (most recent call last):
    ...
    ValueError: Incomplete flow at 'A'
    """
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
    """Store discharge differences for one declared pair of reach stations.

    Attributes
    ----------
    upstream, downstream : str
        Exact station labels in the order supplied by the caller.
    delta_peak_m3s : float
        Downstream minus upstream signed sample maximum, in m³/s.
    delta_net_m3 : float
        Downstream minus upstream net volume, in m³.
    peak_flag, volume_flag : bool
        Whether each absolute difference strictly exceeds its own review limit.
    """

    upstream: str
    downstream: str
    delta_peak_m3s: float
    delta_net_m3: float
    peak_flag: bool
    volume_flag: bool


def reach_changes(
    flows: Mapping[str, Discharge], pairs: Sequence[tuple[str, str]], *, peak_limit_m3s: float, volume_limit_m3: float
) -> list[ReachChange]:
    """Screen downstream minus upstream differences for declared reaches.

    Parameters
    ----------
    flows : Mapping of str to Discharge
        Discharge summaries keyed by station label. Use a common event,
        observation window and flow orientation.
    pairs : sequence of tuple of str
        Ordered upstream and downstream labels for each reach. Each pair must
        contain two distinct known labels.
    peak_limit_m3s, volume_limit_m3 : float
        Finite nonnegative limits for absolute peak and net volume differences,
        in m³/s and m³, respectively.

    Returns
    -------
    list of ReachChange
        Signed differences and strict exceedance flags in the supplied pair order.

    Raises
    ------
    ValueError
        If a review limit is invalid, a pair reuses a station or names an
        absent station, or a computed difference is nonfinite.

    Notes
    -----
    Station peaks can occur at different times. Routing, storage and lateral
    inflows may explain the differences. The screen alone cannot establish a
    reach mass balance.
    """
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
    """Store activity changes and tied leaders across declared paths.

    Attributes
    ----------
    newly_active, no_longer_active : tuple of str
        Sorted path labels that crossed the forward-volume limit between
        revisions, in the rising and falling directions respectively.
    baseline_leaders, revised_leaders : tuple of str
        Sorted labels tied for largest forward volume among active paths in each
        revision. Empty when no paths are active in that revision.
    """

    newly_active: tuple[str, ...]
    no_longer_active: tuple[str, ...]
    baseline_leaders: tuple[str, ...]
    revised_leaders: tuple[str, ...]


def compare_paths(
    baseline: Mapping[str, Discharge], revised: Mapping[str, Discharge], *, active_above_m3: float
) -> PathChange:
    """Compare forward-volume activity and leaders across declared flow paths.

    Parameters
    ----------
    baseline, revised : Mapping of str to Discharge
        Summaries with identical nonempty path-label sets. Use distinct,
        non-overlapping paths, consistent orientation and matched event windows.
    active_above_m3 : float
        Finite nonnegative activation threshold for observed forward volume in
        m³. A path is active only when its forward volume exceeds this value.

    Returns
    -------
    PathChange
        Changes in active paths and all active leaders for each revision.

    Raises
    ------
    ValueError
        For an invalid activation threshold, mismatched or empty path sets, or
        any nonfinite forward volume.

    Notes
    -----
    This screen uses the supplied path summaries. It cannot establish path
    connectivity, overlap or the completeness of the declared crossings.
    """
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
    """Find station traces that agree at every common observed timestamp.

    Parameters
    ----------
    data : POWaveMeasurement
        One selected PO measurement with a shared clock, source unit and, for
        levels, vertical datum. Supply at least two observations on a strictly
        increasing time axis and a finite sample at each timestamp per station.
    absolute_tolerance : float
        Finite nonnegative tolerance in the measurement's source unit.
    max_gap_h : float
        Finite positive maximum supported sample spacing in model hours,
        subject to time-axis rounding tolerance.

    Returns
    -------
    list of tuple of str
        Alphabetically ordered station pairs whose signed samples differ by at
        most the tolerance at every timestamp. Both traces must have a
        sample range strictly larger than the same tolerance.

    Raises
    ------
    ValueError
        For an invalid limit or time axis, fewer than two observations, or
        incomplete or nonfinite samples.

    Notes
    -----
    The pair search grows quadratically with the number of stations. Agreement
    of sampled values alone cannot establish equivalent location or purpose.
    """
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
    """Store leader and pairwise ranking differences for paired pattern peaks.

    Attributes
    ----------
    first_leaders, second_leaders : tuple of str
        Sorted pattern identifiers tied for the highest peak in each dataset.
    reversed_pairs, comparable_pairs : int
        Counts of unordered pattern pairs with opposite strict order and with
        strict order in both datasets, respectively.
    discordance : float or None
        Dimensionless fraction of comparable pairs that reverse order, or
        ``None`` when no pairs are comparable.
    """

    first_leaders: tuple[str, ...]
    second_leaders: tuple[str, ...]
    reversed_pairs: int
    comparable_pairs: int
    discordance: float | None


def pattern_disagreement(
    first: Mapping[str, float], second: Mapping[str, float], *, expected: Sequence[str]
) -> PatternChange:
    """Count strict ordering reversals of paired temporal-pattern peaks.

    Parameters
    ----------
    first, second : Mapping of str to float
        Finite signed peaks keyed by matching pattern identifier. Use a
        consistent unit and sign convention within each mapping and match events
        by duration, probability, scenario and storm identity.
    expected : sequence of str
        Complete roster with at least two distinct, nonblank pattern identifiers.
        Each mapping must match this roster exactly.

    Returns
    -------
    PatternChange
        Leaders for each dataset, pair counts and a dimensionless discordance
        fraction, which is unknown if no pairs are comparable.

    Raises
    ------
    ValueError
        For an invalid roster, incomplete or mismatched mappings, or nonfinite peaks.

    Notes
    -----
    Each unordered pair votes only when both datasets order it strictly.
    Discordance is the number of reversals divided by the number of comparable
    pairs. This comparison uses ranks and does not quantify peak magnitude changes.
    """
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
