"""Observed road closure endpoints across one explicitly scheduled event population."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from math import isfinite

from ..project_criteria import Assessment, Criterion, Observation, assess_project
from .closure_intervals import IntervalMethod
from .roadway_closure import ClosureAssessment, HydraulicSeries, TrafficabilityPolicy, assess_trafficability


@dataclass(frozen=True, slots=True)
class ClosureReview:
    """Observed endpoints can coexist with gaps. A reversal invalidates a single bracket."""

    assessment: Assessment
    aep_percent: dict[str, float]
    events: dict[str, ClosureAssessment]
    rejected: dict[str, str]
    rarest_open_pct: float | None
    most_frequent_closed_pct: float | None

    @property
    def reversal(self) -> bool:
        """Whether a rarer observed event stayed open after a more frequent closure."""
        return (
            self.rarest_open_pct is not None
            and self.most_frequent_closed_pct is not None
            and self.rarest_open_pct < self.most_frequent_closed_pct
        )


def _index(
    series: Sequence[HydraulicSeries], planned: Mapping[str, float], location: str
) -> dict[str, HydraulicSeries]:
    indexed: dict[str, HydraulicSeries] = {}
    cohorts: set[tuple[str, str, str]] = set()
    for event in series:
        identity = event.identity
        if identity.location != location or identity.aep not in planned or identity.aep in indexed:
            msg = f"Unplanned or duplicate road observation at {identity.location!r} for {identity.aep!r}"
            raise ValueError(msg)
        cohorts.add((identity.scenario, identity.duration, identity.tp))
        indexed[identity.aep] = event
    if len(cohorts) > 1:
        msg = "Use one scenario, duration and temporal pattern per road review"
        raise ValueError(msg)
    return indexed


def review_road_closures(
    series: Sequence[HydraulicSeries],
    policy: TrafficabilityPolicy,
    *,
    location: str,
    aep_percent: Mapping[str, float],
    max_gap_hours: float,
    method: IntervalMethod = "linear",
) -> ClosureReview:
    """Assess observed closures without assigning a design immunity.

    Parameters
    ----------
    series : sequence of HydraulicSeries
        Single location, scenario, duration and temporal pattern. The identity's
        AEP label joins each series to one independently scheduled event.
    policy : TrafficabilityPolicy
        Project rule and source. Equality is open. A sampled exceedance counts
        even at a censored endpoint. Intervals use assess_trafficability.
    location : str
        Expected road segment.
    aep_percent : mapping
        Opaque event labels mapped to distinct annual probabilities in percent.
    max_gap_hours : float
        Positive, justified upper bound on adjacent sample spacing in hours.
    method : {"linear", "previous"}
        Interpolation within each observation window.

    Returns
    -------
    ClosureReview
        Sampled peak checks, intervals and rejection reasons. A missing or
        rejected case withholds the governing event. Censored durations remain
        lower bounds. Endpoints are tested observations without interpolation
        across probabilities or extrapolation beyond the observed windows.

    Raises
    ------
    ValueError
        Invalid schedule, configuration, mixed cohorts or ambiguous identities.

    Examples
    --------
    >>> from ryan_library.functions.hydrology.roadway_closure import EventIdentity
    >>> road = HydraulicSeries(EventIdentity("Test", "R", aep="A"), (0, 1), depth=(0, 0.2))
    >>> review = review_road_closures([road], TrafficabilityPolicy("depth", 0.2, "Test rule"),
    ...     location="R", aep_percent={"A": 10, "B": 5}, max_gap_hours=1)
    >>> review.rarest_open_pct, review.assessment.unverified_cases
    (10, ('B',))
    """
    if (
        type(max_gap_hours) not in (int, float)
        or not isfinite(max_gap_hours)
        or max_gap_hours <= 0
        or method not in ("linear", "previous")
    ):
        msg = "Supply a positive finite maximum gap in hours and a valid interval method"
        raise ValueError(msg)
    if any(type(p) not in (int, float) or not 0 < p <= 100 for p in aep_percent.values()) or len(
        set(aep_percent.values())
    ) != len(aep_percent):
        msg = "Supply distinct AEP percentages in (0, 100]"
        raise ValueError(msg)
    rule = Criterion(
        rule_id="observed-road-peak",
        asset=location,
        metric=policy.criterion,
        unit=policy.units,
        operator="<=",
        limit=policy.threshold,
        clause=policy.description,
        cases=tuple(aep_percent),
    )
    indexed = _index(series, aep_percent, location)
    events: dict[str, ClosureAssessment] = {}
    rejected: dict[str, str] = {}
    observations: list[Observation] = []
    for case, event in indexed.items():
        if not event.identity.source.strip():
            rejected[case] = "Missing source"
            continue
        try:
            result = assess_trafficability(event, policy, max_gap_hours=max_gap_hours, method=method)
        except ValueError as exc:
            rejected[case] = str(exc)
            continue
        events[case] = result
        observations.append(
            Observation(
                asset=location,
                metric=rule.metric,
                case=case,
                unit=rule.unit,
                value=max(result.criterion_values),
                source=event.identity.source,
            )
        )
    (assessment,) = assess_project((rule,), observations)
    opened = min((aep_percent[c.case] for c in assessment.checks if c.status == "pass"), default=None)
    closed = max((aep_percent[c.case] for c in assessment.checks if c.status == "fail"), default=None)
    return ClosureReview(assessment, dict(aep_percent), events, rejected, opened, closed)
