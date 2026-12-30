"""Review signed changes in scheduled peak extracts from two model revisions.

Build a result review with result_revisions.compare_revisions, supplying the
independent expected_items roster. For example, a single water level site
at 1% AEP and a 50 mm absolute tolerance could use the following schedule.

    sites = {"A": ScheduledPeak(PeakKey("run1", "Bridge", "Level"), "Existing", 1, "m", "0.05", "Brief §4")}
    check = boundary_sensitivity(results, sites, inputs=dependencies,
                                 boundary="tailwater", distances_m={"Bridge": 120.0})

The caller establishes matching extraction methods, run context and datums.
A sensitivity comparison checks reviewed input evidence. It cannot establish
which files the solver actually loaded or whether the effect is acceptable.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from math import isfinite
from typing import Literal

from pandas import DataFrame

from ..dependency_revisions import RevisionReview as DependencyReview
from ..report_reconciliation import Entry, fixed_point_number
from ..result_revisions import RevisionReview
from .population_review import PeakKey, PopulationPlan, population_table


@dataclass(frozen=True, slots=True)
class ScheduledPeak:
    """Independent context and inclusive absolute tolerance in the peak's own units."""

    key: PeakKey
    scenario: str
    aep_pct: float
    unit: str
    tolerance: str
    tolerance_reference: str

    def __post_init__(self) -> None:
        """Validate scenario, units, AEP and absolute tolerance."""
        if any(not label.strip() for label in (self.scenario, self.unit, self.tolerance_reference)):
            msg = "Supply scenario, unit and tolerance reference"
            raise ValueError(msg)
        if isinstance(self.aep_pct, bool) or not 0 < self.aep_pct <= 100:
            msg = "Supply AEP as a percentage in (0, 100]"
            raise ValueError(msg)
        if fixed_point_number(self.tolerance) < 0:
            msg = "Expected a nonnegative absolute tolerance"
            raise ValueError(msg)

    def accepts(self, entry: Entry) -> bool:
        """Check against the independent plan even if both extracts agree."""
        return (
            entry.kind == "peak"
            and (entry.run_id, entry.location, entry.quantity) == (self.key.run, self.key.location, self.key.quantity)
            and entry.scenario == self.scenario
            and entry.unit == self.unit
            and float(entry.aep_pct) == self.aep_pct
        )


@dataclass(frozen=True, slots=True)
class PeakChange:
    """Candidate minus baseline, with original context and evidence on both sides."""

    scheduled: ScheduledPeak
    before: Entry
    after: Entry
    delta: float
    exceeds: bool
    distance_m: float | None


@dataclass(frozen=True, slots=True)
class PeakReview:
    """Review holds take precedence over changes. Keep the linked revision evidence."""

    results: RevisionReview
    pairs: tuple[PeakChange, ...]
    holds: tuple[str, ...]

    @property
    def status(self) -> Literal["Hold", "Review", "Within tolerance"]:
        """Prioritise incomplete evidence over tolerance and context checks."""
        if self.holds or not self.pairs:
            return "Hold"
        if any(p.exceeds for p in self.pairs) or any(set(row.differences) - {"value"} for row in self.results.changes):
            return "Review"
        return "Within tolerance"


def _change(before: Entry, after: Entry, spec: ScheduledPeak, distance: float | None) -> PeakChange:
    # Compare the reviewed fixed-point fields in their shared smallest printed
    # unit so 1.85 minus 1.80 is exactly at a 0.05 threshold.
    values = (before.value, after.value, spec.tolerance)
    places = max(len(value.partition(".")[2]) for value in values)
    old, new, limit = (int(value.replace(".", "") + "0" * (places - len(value.partition(".")[2]))) for value in values)
    delta = new - old
    return PeakChange(spec, before, after, delta / (10**places), abs(delta) > limit, distance)


def _review(
    results: RevisionReview,
    schedule: Mapping[str, ScheduledPeak],
    holds: list[str],
    *,
    distances: Mapping[str, float] | None = None,
    populations: tuple[dict[PeakKey, float], dict[PeakKey, float]] | None = None,
) -> PeakReview:
    if not results.expected_items or set(results.expected_items) != set(schedule):
        msg = "Result review must use exactly the scheduled item IDs"
        raise ValueError(msg)
    contexts = {(spec.key.run, spec.scenario, spec.aep_pct) for spec in schedule.values()}
    if len(contexts) != len({spec.key.run for spec in schedule.values()}):
        msg = "A run must have one scenario and AEP across all scheduled locations"
        raise ValueError(msg)
    if len({spec.key for spec in schedule.values()}) != len(schedule):
        msg = "Duplicate run, location and quantity in schedule"
        raise ValueError(msg)
    holds.extend(f"{side}: missing {item}" for side, item in results.missing)
    holds.extend(f"{side}: unexpected {item}" for side, item in results.unexpected)
    pairs: list[PeakChange] = []
    for row in results.rows:
        spec = schedule.get(row.item)
        old, new = row.previous, row.current
        if spec is None or old is None or new is None:
            continue
        if not spec.accepts(old) or not spec.accepts(new):
            holds.append(f"{row.item}: incompatible peak context")
            continue
        if populations and (
            populations[0].get(spec.key) != float(old.value) or populations[1].get(spec.key) != float(new.value)
        ):
            holds.append(f"{row.item}: unverified or inconsistent source peak")
            continue
        pairs.append(_change(old, new, spec, distances[spec.key.location] if distances else None))
    if distances is not None and holds:
        pairs.clear()
    return PeakReview(results, tuple(pairs), tuple(holds))


def _verified(
    side: str, plan: PopulationPlan, peaks: DataFrame, expected: set[PeakKey], holds: list[str]
) -> dict[PeakKey, float]:
    if set(plan.required) != expected:
        msg = f"{side}: population plan differs from scheduled peaks"
        raise ValueError(msg)
    checks = population_table(plan, peaks)
    valid: set[PeakKey] = set()
    fields = ["result_run", "result_location", "result_quantity", "review_status", "reason"]
    for run, site, metric, status, reason in checks[fields].itertuples(index=False, name=None):
        if status == "Matched":
            valid.add(PeakKey(run, site, metric))
        else:
            holds.append(f"{side}: {run} {reason}")
    values: dict[PeakKey, float] = {}
    if not peaks.empty:
        columns = ["internalName", "Location", "Type", "AbsMax"]
        for run, site, metric, value in peaks[columns].itertuples(index=False, name=None):
            key = PeakKey(run, site, metric)
            if key in valid:
                values[key] = float(value)
    return values


def peak_regression(
    results: RevisionReview,
    schedule: Mapping[str, ScheduledPeak],
    *,
    previous_plan: PopulationPlan,
    previous_peaks: DataFrame,
    current_plan: PopulationPlan,
    current_peaks: DataFrame,
) -> PeakReview:
    """Verify scheduled peaks against launch and receipt evidence for both revisions.

    Parameters
    ----------
    results : RevisionReview
        Previous and current extracts aligned by independently expected item ID.
    schedule : mapping of str to ScheduledPeak
        One entry per expected item with run, site, quantity, scenario, AEP
        in percent and an inclusive absolute tolerance in the declared unit.
    previous_plan : PopulationPlan
        Required baseline peaks and source evidence.
    previous_peaks : pandas.DataFrame
        Baseline source table with unrounded AbsMax values.
    current_plan : PopulationPlan
        Corresponding plan for the candidate revision.
    current_peaks : pandas.DataFrame
        Candidate peaks with matching run, location, quantity and units.

    Returns
    -------
    PeakReview
        Signed candidate minus baseline changes and evidence holds. Verified
        pairs remain available for diagnosis even if another item is on hold.

    Raises
    ------
    ValueError
        Inconsistent schedules, duplicated keys or incompatible population plans.

    Notes
    -----
    Supply common datums and extraction methods. Compare absolute differences
    at the shared printed precision. Missing deliverable links hold the review.
    Changed links or references require review even for unchanged peaks. See
    ``population_table`` for the full ledgers.
    """
    holds = [f"{side}: unmapped {item}" for side, item in results.unmapped]
    expected = {spec.key for spec in schedule.values()}
    before = _verified(results.previous_revision, previous_plan, previous_peaks, expected, holds)
    after = _verified(results.current_revision, current_plan, current_peaks, expected, holds)
    return _review(results, schedule, holds, populations=(before, after))


def boundary_sensitivity(
    results: RevisionReview,
    schedule: Mapping[str, ScheduledPeak],
    *,
    inputs: DependencyReview,
    boundary: str,
    distances_m: Mapping[str, float],
) -> PeakReview:
    """Compare peaks across a single reviewed active boundary perturbation per run.

    Parameters
    ----------
    results : RevisionReview
        Previous and current extracts aligned by independently expected item ID.
    schedule : mapping of str to ScheduledPeak
        One entry per expected item with run, site, quantity, scenario, AEP
        in percent and an inclusive absolute tolerance in the declared unit.
    inputs : DependencyReview
        Evidence from dependency_revisions.compare_revisions for all model,
        command and input roles, using the same revision labels and run IDs.
    boundary : str
        Name of the active dependency expected to change in content alone.
    distances_m : mapping of str to float
        One finite nonnegative distance in metres per site. Establish the
        distance convention and projected CRS before supplying these values.

    Returns
    -------
    PeakReview
        Signed changes with site distances. A hold suppresses all pairs.
        Deliverable links are optional for this diagnostic.

    Raises
    ------
    ValueError
        Revision labels, distance coverage, values or scheduled keys are invalid.

    Notes
    -----
    Confirm the intended physical perturbation separately. Evidence of a
    changed file cannot establish what the solver loaded or prove causality.

    Examples
    --------
    A 50 mm inclusive limit on a level reported in metres at 1% AEP.

    >>> site = ScheduledPeak(PeakKey("run1", "Bridge", "Level"), "Existing", 1, "m", "0.05", "Brief §4")
    >>> site.tolerance, site.unit
    ('0.05', 'm')
    """
    if (inputs.baseline, inputs.candidate) != (results.previous_revision, results.current_revision):
        msg = "Input and result revision labels must agree"
        raise ValueError(msg)
    sites = {spec.key.location for spec in schedule.values()}
    if set(distances_m) != sites or any(isinstance(d, bool) or not isfinite(d) or d < 0 for d in distances_m.values()):
        msg = "Supply one finite nonnegative distance per scheduled site"
        raise ValueError(msg)
    runs = {spec.key.run for spec in schedule.values()}
    changed: set[str] = set()
    holds: list[str] = []
    for row in inputs.rows:
        run = row.role.run
        if row.gaps or run not in runs:
            holds.append(f"{row.role}: incomplete or unplanned evidence")
        elif row.role.dependency == boundary:
            if row.changes == ("content_changed",) and row.before and row.before.active:
                changed.add(run)
        elif not row.matches:
            holds.append(f"{row.role}: unrelated input changed")
    holds.extend(f"{run}: missing active perturbation of {boundary}" for run in sorted(runs - changed))
    return _review(results, schedule, holds, distances=distances_m)
