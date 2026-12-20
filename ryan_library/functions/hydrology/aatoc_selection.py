"""Explicit complete-ensemble selection before frequency integration."""

from collections.abc import Sequence
from dataclasses import dataclass
from itertools import product
from math import isfinite
from statistics import fmean
from typing import Literal

from .aatoc import FrequencyDuration
from .roadway_closure import ClosureAssessment, EventIdentity

TPStatistic = Literal["upper_median", "mean"]


@dataclass(frozen=True)
class DesignEvent:
    """Closure summary, with source identity and calculation method."""

    frequency: float
    storm_duration_hours: float
    identity: EventIdentity
    closure_hours: float
    censored: bool
    policy_provenance: str

    @classmethod
    def from_assessment(
        cls, assessment: ClosureAssessment, *, frequency: float, storm_duration_hours: float
    ) -> "DesignEvent":
        """Keep small event summaries, not the underlying hydrographs."""
        provenance = (
            f"{assessment.policy_description}; {assessment.criterion}; threshold={assessment.threshold!r}; "
            f"units={assessment.units}; magnitude={assessment.magnitude}; "
            f"method={assessment.result.method}; max_gap_hours={assessment.result.max_gap_hours!r}"
        )
        return cls(
            frequency,
            storm_duration_hours,
            assessment.identity,
            assessment.result.total_hours,
            assessment.result.censored,
            provenance,
        )


@dataclass(frozen=True)
class DurationSelection:
    """Selected frequency point plus all contributing design events."""

    point: FrequencyDuration
    critical_storm_hours: float
    representative_tp: str | None
    tp_statistic: TPStatistic
    events: tuple[DesignEvent, ...]


def _validate_events(events: Sequence[DesignEvent]) -> None:
    if not events:
        msg = "At least one design event is required"
        raise ValueError(msg)
    if any(not event.identity.source_directory.strip() for event in events):
        msg = "Design event requires a known source directory or explicit cohort scope"
        raise ValueError(msg)
    scopes = {
        (event.identity.source_directory, event.identity.location, event.identity.scenario, event.policy_provenance)
        for event in events
    }
    if len(scopes) != 1:
        msg = "Do not pool different source directories, locations, scenarios or policies"
        raise ValueError(msg)
    for event in events:
        if (
            event.censored
            or not isfinite(event.closure_hours)
            or event.closure_hours < 0
            or not event.identity.source.strip()
            or not event.identity.location.strip()
            or not event.policy_provenance.strip()
        ):
            msg = "Design event requires uncensored finite closure and source/policy provenance"
            raise ValueError(msg)


def _statistic(events: Sequence[DesignEvent], statistic: TPStatistic) -> tuple[float, str | None]:
    if statistic == "mean":
        return fmean(event.closure_hours for event in events), None
    ranked = sorted(events, key=lambda event: (event.closure_hours, event.identity.tp))
    representative = ranked[len(ranked) // 2]
    return representative.closure_hours, representative.identity.tp


def select_critical_durations(
    events: Sequence[DesignEvent],
    *,
    expected_frequencies: Sequence[float],
    expected_storm_hours: Sequence[float],
    expected_tps: Sequence[str],
    tp_statistic: TPStatistic,
) -> tuple[DurationSelection, ...]:
    """Require an explicit complete rectangular TP/duration/frequency grid.

    Require a common nonempty source directory or explicit in-memory cohort
    scope. Select the maximum duration-bin statistic at each frequency; ties choose
    the shortest storm. Upper median uses the actual upper-middle TP (ties
    ordered by TP identifier). Mean is an expectation, not a representative
    TP. Censored and duplicate members are refused, not treated as zero.
    """
    if tp_statistic not in ("mean", "upper_median"):
        msg = "Unsupported TP statistic"
        raise ValueError(msg)
    _validate_events(events)
    if not all(isfinite(frequency) and frequency >= 0 for frequency in expected_frequencies):
        msg = "Invalid expected frequencies"
        raise ValueError(msg)
    if not all(isfinite(hours) and hours > 0 for hours in expected_storm_hours):
        msg = "Invalid expected storm durations"
        raise ValueError(msg)
    expected = set(product(expected_frequencies, expected_storm_hours, expected_tps))
    if (
        not expected
        or any(not tp.strip() for tp in expected_tps)
        or len(expected) != len(expected_frequencies) * len(expected_storm_hours) * len(expected_tps)
    ):
        msg = "Expected cohort must be nonempty and unique"
        raise ValueError(msg)
    observed = {(event.frequency, event.storm_duration_hours, event.identity.tp): event for event in events}
    if len(observed) != len(events) or observed.keys() != expected:
        msg = "Missing, duplicate or unexpected frequency/duration/TP members"
        raise ValueError(msg)

    selections: list[DurationSelection] = []
    for frequency in sorted(expected_frequencies):
        candidates: list[tuple[float, float, str | None]] = []
        for hours in sorted(expected_storm_hours):
            members = tuple(observed[frequency, hours, tp] for tp in sorted(expected_tps))
            duration, tp = _statistic(members, tp_statistic)
            candidates.append((duration, hours, tp))
        duration, hours, tp = max(candidates, key=lambda candidate: (candidate[0], -candidate[1]))
        scope = tuple(event for event in events if event.frequency == frequency)
        description = (
            f"{scope[0].identity.location}; {scope[0].identity.scenario}; "
            f"{scope[0].policy_provenance}; {tp_statistic}; critical storm={hours!r} h; TP={tp!r}"
        )
        point = FrequencyDuration(frequency, duration, description)
        selections.append(DurationSelection(point, hours, tp, tp_statistic, scope))
    return tuple(selections)
