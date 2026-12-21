"""Review influence of individual discharge peaks on median-based duration selection."""

from collections.abc import Iterable
from dataclasses import dataclass
from math import isfinite

from ..ensemble_statistics import summarise_ensemble


@dataclass(frozen=True)
class StormPeak:
    """One run from a named site/scenario/frequency cohort, in minutes and m³/s."""

    cohort: str
    run_id: str
    duration_min: int
    tp: int
    peak_m3s: float


@dataclass(frozen=True)
class DurationReview:
    """Arithmetic median plus the actual upper-middle observation and range."""

    duration_min: int
    median_m3s: float
    representative: StormPeak
    minimum_m3s: float
    maximum_m3s: float

    @property
    def representative_excess_m3s(self) -> float:
        """Difference between upper-middle run and arithmetic median."""
        return self.representative.peak_m3s - self.median_m3s


@dataclass(frozen=True)
class Omission:
    """A diagnostic perturbation, never a replacement design cohort."""

    removed: StormPeak
    revised_duration_median_m3s: float
    critical_durations_min: tuple[int, ...]


@dataclass(frozen=True)
class StormReview:
    """Ranked complete ensemble and the effects of removing one observation at a time."""

    ranked: tuple[DurationReview, ...]
    critical_durations_min: tuple[int, ...]
    gap_m3s: float
    gap_percent: float | None
    omissions: tuple[Omission, ...]

    @property
    def upper_middle_durations_min(self) -> tuple[int, ...]:
        """Winning durations when the actual upper-middle peak is ranked instead."""
        return _winners({item.duration_min: item.representative.peak_m3s for item in self.ranked})

    @property
    def changes(self) -> tuple[Omission, ...]:
        """Omissions that alter the winning set, including ties created or broken."""
        return tuple(item for item in self.omissions if item.critical_durations_min != self.critical_durations_min)


def _plan(values: Iterable[int], label: str) -> set[int]:
    entries = tuple(values)
    if any(type(value) is not int or value <= 0 for value in entries):
        msg = f"{label} must be positive integers"
        raise ValueError(msg)
    unique = set(entries)
    if len(unique) != len(entries) or len(unique) < 2:
        msg = f"{label} must contain at least two entries and no duplicates"
        raise ValueError(msg)
    return unique


def _winners(medians: dict[int, float]) -> tuple[int, ...]:
    highest = max(medians.values())
    return tuple(sorted(duration for duration, value in medians.items() if value == highest))


def _validated_groups(
    peaks: Iterable[StormPeak], durations_min: Iterable[int], tps: Iterable[int]
) -> dict[int, list[StormPeak]]:
    durations = _plan(durations_min, "durations_min")
    patterns = _plan(tps, "tps")
    groups: dict[int, list[StormPeak]] = {d: [] for d in sorted(durations)}
    missing = {(d, tp) for d in durations for tp in patterns}
    runs: set[str] = set()
    cohorts: set[str] = set()
    for row in peaks:
        if any(type(label) is not str or not label or label.strip() != label for label in (row.cohort, row.run_id)):
            msg = "cohort and run_id are required"
            raise ValueError(msg)
        cohorts.add(row.cohort)
        if len(cohorts) > 1:
            msg = "mixed cohorts"
            raise ValueError(msg)
        if row.run_id in runs:
            msg = f"duplicate run_id {row.run_id}"
            raise ValueError(msg)
        runs.add(row.run_id)
        key = row.duration_min, row.tp
        if type(row.duration_min) is not int or type(row.tp) is not int or key not in missing:
            msg = f"unexpected or duplicate duration/TP {key}"
            raise ValueError(msg)
        if type(row.peak_m3s) not in (int, float) or not isfinite(row.peak_m3s) or row.peak_m3s < 0:
            msg = f"expected finite nonnegative discharge for {row.run_id}"
            raise ValueError(msg)
        missing.remove(key)
        groups[row.duration_min].append(row)
    if missing:
        msg = f"missing duration/TP pairs: {sorted(missing)}"
        raise ValueError(msg)

    return groups


def review_storms(peaks: Iterable[StormPeak], *, durations_min: Iterable[int], tps: Iterable[int]) -> StormReview:
    """Review arithmetic medians and single-run sensitivity for one complete ensemble.

    Parameters
    ----------
    peaks
        Nonnegative discharge peaks in m³/s for one site, scenario and frequency.
    durations_min, tps
        Independently specified positive integer durations and temporal pattern IDs.

    Returns
    -------
    StormReview
        Rankings, all ties and each diagnostic omission. No design selection is changed.

    Raises
    ------
    ValueError
        Missing, repeated, unexpected or invalid records or incomplete plans.

    Notes
    -----

    Exact median ties are co-critical. Equal peak observations sort by ascending
    numeric TP. Gap percent is relative to the highest median, undefined at zero.
    With [5, 8, 12, 14] versus four 9s, 10 beats 9. Omitting 12 or 14 reverses this.
    """
    groups = _validated_groups(peaks, durations_min, tps)
    summaries: list[DurationReview] = []
    for duration, rows in groups.items():
        rows.sort(key=lambda row: (row.peak_m3s, row.tp))
        summary = summarise_ensemble([row.peak_m3s for row in rows], statistic="median", representative="upper_middle")
        if summary.index is None:
            msg = "The complete storm ensemble has no upper-middle representative"
            raise ValueError(msg)
        representative = rows[summary.index]
        summaries.append(DurationReview(duration, summary.value, representative, rows[0].peak_m3s, rows[-1].peak_m3s))

    summaries.sort(key=lambda item: (-item.median_m3s, item.duration_min))
    medians = {item.duration_min: item.median_m3s for item in summaries}
    highest = summaries[0].median_m3s
    gap = highest - summaries[1].median_m3s
    omissions: list[Omission] = []
    for duration, rows in groups.items():
        for removed in rows:
            remaining = [row.peak_m3s for row in rows if row.tp != removed.tp]
            revised = summarise_ensemble(remaining, statistic="median").value
            omissions.append(Omission(removed, revised, _winners(medians | {duration: revised})))
    return StormReview(
        tuple(summaries), _winners(medians), gap, gap / highest * 100 if highest else None, tuple(omissions)
    )
