"""Assemble explicit PO closure and optional annualisation report tables."""

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, fields
from math import isfinite

from pandas import DataFrame

from .. import ensemble_settings as params
from ..hydrology.aatoc import FrequencyBasis, FrequencyContribution, annualise_closure
from ..hydrology.aatoc_selection import DesignEvent, TPStatistic, annualisation_policy, select_critical_durations
from ..hydrology.closure_intervals import ClosureInterval, IntervalMethod
from ..hydrology.closure_reporting import (
    annualisation_summary_record,
    closure_interval_records,
    closure_summary_record,
)
from ..hydrology.roadway_closure import ClosureAssessment, EventIdentity, TrafficabilityPolicy, assess_trafficability
from .roadway_closure_po import iter_po_closure_events


@dataclass(frozen=True)
class POAnnualisationOptions:
    """Explicit mapping of source labels and expected complete design cohort.

    Frequencies are fractional AEPs or annual rates, according to basis.
    Tail parameters have the integration-coordinate units in annualise_closure.
    None leaves an unobserved tail uncovered. One scope per report is required.
    """

    frequency_by_label: Mapping[str, float]
    storm_hours_by_label: Mapping[str, float]
    expected_tps: tuple[str, ...]
    tp_statistic: TPStatistic
    basis: FrequencyBasis
    rare_tail_hours: float | None
    frequent_zero_cutoff: float | None
    method_provenance: str
    statistic: params.Statistic | None = None
    representative: params.Representative | None = None
    critical_ranking: params.CriticalRanking | None = None

    def __post_init__(self) -> None:
        """Validate the selection policy when constructing the options."""
        self.selection_policy()

    def selection_policy(self) -> params.Policy:
        """Resolve the separate selection settings and the legacy TP statistic defaults."""
        return annualisation_policy(
            self.tp_statistic,
            statistic=self.statistic,
            representative=self.representative,
            critical_ranking=self.critical_ranking,
        )


@dataclass(frozen=True)
class POIntervalOptions:
    """Opt-in single-field PO policy, with explicit observation support."""

    policy: TrafficabilityPolicy
    max_gap_hours: float
    method: IntervalMethod = "linear"
    annualisation: POAnnualisationOptions | None = None

    def __post_init__(self) -> None:
        """Reject unsupported observation gaps, field combinations and interpolation."""
        if not isfinite(self.max_gap_hours) or self.max_gap_hours <= 0:
            msg = "PO interval mode requires a positive finite maximum supported gap"
            raise ValueError(msg)
        if self.policy.criterion == "depth_velocity":
            msg = "PO interval mode accepts one measured field; use aligned HydraulicSeries for depth-velocity"
            raise ValueError(msg)
        if self.method not in ("linear", "previous"):
            msg = "PO interval method must be linear or previous"
            raise ValueError(msg)


def _design_event(assessment: ClosureAssessment, options: POAnnualisationOptions) -> DesignEvent:
    identity = assessment.identity
    try:
        frequency = options.frequency_by_label[identity.aep]
        storm_hours = options.storm_hours_by_label[identity.duration]
    except KeyError as exc:
        msg = f"Event {identity.source!r} has an unmapped frequency or duration label: {exc}"
        raise ValueError(msg) from exc
    return DesignEvent.from_assessment(assessment, frequency=frequency, storm_duration_hours=storm_hours)


def _annualisation_tables(events: Sequence[DesignEvent], options: POAnnualisationOptions) -> dict[str, DataFrame]:
    selected = select_critical_durations(
        events,
        expected_frequencies=tuple(options.frequency_by_label.values()),
        expected_storm_hours=tuple(options.storm_hours_by_label.values()),
        expected_tps=options.expected_tps,
        tp_statistic=options.tp_statistic,
        statistic=options.statistic,
        representative=options.representative,
        critical_ranking=options.critical_ranking,
    )
    result = annualise_closure(
        [item.point for item in selected],
        basis=options.basis,
        rare_tail_hours=options.rare_tail_hours,
        frequent_zero_cutoff=options.frequent_zero_cutoff,
        method_provenance=options.method_provenance,
    )
    scope = events[0].identity
    policy = options.selection_policy()
    provenance = {
        "source_directory": scope.source_directory,
        "location": scope.location,
        "scenario": scope.scenario,
    }
    return {
        "Annual_Closure": DataFrame([{**provenance, **annualisation_summary_record(result)}]),
        "Frequency_Ranges": DataFrame(
            [asdict(part) for part in result.contributions],
            columns=[field.name for field in fields(FrequencyContribution)],
        ),
        "Critical_Durations": DataFrame(
            [
                {
                    **asdict(item.point),
                    "critical_storm_hours": item.critical_storm_hours,
                    "representative_tp": item.representative_tp,
                    "tp_statistic": item.tp_statistic,
                    "event_count": len(item.events),
                    "statistic": policy.statistic.value,
                    "representative": policy.representative.value,
                    "representative_hours": item.representative_hours,
                    "critical_ranking": policy.critical_ranking.value,
                    "critical_ranking_hours": item.ranking_hours,
                }
                for item in selected
            ]
        ),
    }


def build_po_interval_tables(
    po_df: DataFrame, *, measurement_type: str, options: POIntervalOptions, source_complete: bool
) -> dict[str, DataFrame]:
    """Assess closure intervals for one PO measurement type.

    Parameters
    ----------
    po_df : DataFrame
        Observations with Type, Location, Time in hours and Value in the criterion
        units. Preserve source paths and event labels when combining runs.
    measurement_type : str
        PO type corresponding to the selected criterion. Matching ignores case.
    options : POIntervalOptions
        Single-field trafficability policy, maximum supported gap in hours and
        interpolation method. Annualisation requires an explicit cohort and mappings for
        frequency and storm duration.
    source_complete : bool
        Confirm the frame retains complete observations after checking upstream
        rejection evidence.

    Returns
    -------
    dict
        Closure_Events and Closure_Intervals tables plus annualisation tables when
        requested. A usable event can have no closed intervals.

    Raises
    ------
    ValueError
        If no matching observations exist, a source is unusable or an event
        lacks a required annualisation mapping. No dry events are inferred.
    """
    field = options.policy.criterion
    if field == "depth_velocity":
        msg = "Aligned multivariate state is required for depth-velocity"
        raise ValueError(msg)
    summaries: list[dict[str, object]] = []
    intervals: list[dict[str, object]] = []
    design_events: list[DesignEvent] = []
    for event in iter_po_closure_events(
        po_df, measurement_type=measurement_type, field=field, source_complete=source_complete
    ):
        if event.series is None:
            msg = f"Unusable PO event {event.identity}: {event.error}"
            raise ValueError(msg)
        assessment = assess_trafficability(
            event.series, options.policy, max_gap_hours=options.max_gap_hours, method=options.method
        )
        summaries.append(closure_summary_record(assessment))
        identity = asdict(event.identity)
        intervals.extend({**identity, **record} for record in closure_interval_records(assessment))
        if options.annualisation is not None:
            design_events.append(_design_event(assessment, options.annualisation))
    if not summaries:
        msg = f"No usable PO observations for measurement type {measurement_type!r}"
        raise ValueError(msg)
    interval_columns = [
        *(field.name for field in fields(EventIdentity)),
        "period",
        *(field.name for field in fields(ClosureInterval)),
        "duration_hours",
    ]
    tables = {
        "Closure_Events": DataFrame(summaries),
        "Closure_Intervals": DataFrame(intervals, columns=interval_columns),
    }
    if options.annualisation is not None:
        tables.update(_annualisation_tables(design_events, options.annualisation))
    return tables
