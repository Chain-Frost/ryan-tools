"""Explicit frequency integration of design-event closure durations.

This is a mathematical implementation, not a claim of workbook equivalence.
An annual-maximum probability integral represents one annual-maximum event,
not all closures in a year. An event-rate integral represents additive closure
hours per year and assumes event durations do not overlap for unique road
closure hours. Poisson conversion from fractional AEP is opt-in.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from itertools import pairwise
from math import fsum, isfinite, log1p
from typing import Literal

FrequencyBasis = Literal["annual_maximum_aep", "event_rate", "poisson_aep"]
RangeKind = Literal["rare_tail", "observed", "frequent_tail"]


@dataclass(frozen=True)
class FrequencyDuration:
    """Fractional AEP or exceedance rate (events/year), with duration in hours."""

    frequency: float
    closure_hours: float
    provenance: str

    def __post_init__(self) -> None:
        if not isfinite(self.frequency) or self.frequency < 0:
            msg = "Frequency must be finite and nonnegative"
            raise ValueError(msg)
        if not isfinite(self.closure_hours) or self.closure_hours < 0 or not self.provenance.strip():
            msg = "Closure hours must be finite and nonnegative, with provenance"
            raise ValueError(msg)


@dataclass(frozen=True)
class FrequencyContribution:
    """One trapezoidal contribution in the actual integration coordinate."""

    lower_frequency: float
    upper_frequency: float
    lower_closure_hours: float
    upper_closure_hours: float
    hours_per_year: float
    kind: RangeKind


@dataclass(frozen=True)
class AnnualisationResult:
    """Audit trail; incomplete integrals must not be labelled full AATOC."""

    basis: FrequencyBasis
    input_points: tuple[FrequencyDuration, ...]
    contributions: tuple[FrequencyContribution, ...]
    rare_tail_hours: float | None
    frequent_zero_cutoff: float | None
    rare_tail_covered: bool
    frequent_tail_covered: bool
    method_provenance: str

    @property
    def complete(self) -> bool:
        return self.rare_tail_covered and self.frequent_tail_covered

    @property
    def integrated_hours_per_year(self) -> float:
        return fsum(part.hours_per_year for part in self.contributions)

    @property
    def integration_units(self) -> str:
        return "fractional AEP" if self.basis == "annual_maximum_aep" else "events/year"

    @property
    def estimate_label(self) -> str:
        if self.basis == "annual_maximum_aep":
            return "Annual-maximum event closure expectation"
        return "Additive annual event closure expectation"


def _coordinate(frequency: float, basis: FrequencyBasis) -> float:
    if basis == "event_rate":
        return frequency
    if basis == "annual_maximum_aep" and frequency <= 1:
        return frequency
    if basis == "poisson_aep" and frequency < 1:
        return -log1p(-frequency)
    msg = "Invalid fractional AEP for selected frequency basis"
    raise ValueError(msg)


def _trapezoid(
    left: tuple[float, float], right: tuple[float, float], kind: RangeKind
) -> FrequencyContribution:
    low, low_hours = left
    high, high_hours = right
    area = (high - low) * (low_hours / 2 + high_hours / 2)
    if not isfinite(area):
        msg = "Nonfinite frequency-integral contribution"
        raise ValueError(msg)
    return FrequencyContribution(low, high, low_hours, high_hours, area, kind)


def _rare_tail(
    first: tuple[float, float], endpoint: float | None
) -> tuple[FrequencyContribution | None, bool]:
    if endpoint is None:
        return None, first[0] == 0
    if not isfinite(endpoint) or endpoint < 0:
        msg = "Rare-tail endpoint must be nonnegative finite hours"
        raise ValueError(msg)
    if first[0] == 0:
        if endpoint != first[1]:
            msg = "Rare-tail endpoint conflicts with observed zero-frequency point"
            raise ValueError(msg)
        return None, True
    return _trapezoid((0, endpoint), first, "rare_tail"), True


def _frequent_tail(
    last: tuple[float, float], cutoff: float | None, basis: FrequencyBasis
) -> tuple[FrequencyContribution | None, bool]:
    if cutoff is None:
        return None, basis == "annual_maximum_aep" and last[0] == 1
    if not isfinite(cutoff) or cutoff < last[0] or (basis == "annual_maximum_aep" and cutoff > 1):
        msg = "Frequent cutoff must be finite, at or beyond last point, within integration domain"
        raise ValueError(msg)
    if cutoff == last[0]:
        if last[1] != 0:
            msg = "Zero cutoff conflicts with last observed closure duration"
            raise ValueError(msg)
        return None, True
    return _trapezoid(last, (cutoff, 0), "frequent_tail"), True


def annualise_closure(
    points: Sequence[FrequencyDuration],
    *,
    basis: FrequencyBasis,
    rare_tail_hours: float | None,
    frequent_zero_cutoff: float | None,
    method_provenance: str,
) -> AnnualisationResult:
    """Integrate a piecewise-linear duration curve in the chosen coordinate.

    Rare-tail hours at coordinate zero are explicit (e.g. last rare-event
    duration for constant continuation). None leaves an uncovered rare tail.
    Frequent cutoff is in INTEGRATION units, not input AEP units after Poisson
    conversion. Duration decreases linearly to zero there and is assumed zero
    beyond. None leaves the frequent tail uncovered unless AEP reaches one.
    No monotonicity adjustment, unobserved tail default or overlapping-event
    correction is imposed. Nonmonotonic observed durations remain visible.
    """
    if basis not in ("annual_maximum_aep", "event_rate", "poisson_aep") or not method_provenance.strip():
        msg = "Explicit frequency basis and method provenance are required"
        raise ValueError(msg)
    if not points:
        msg = "At least one frequency-duration point is required"
        raise ValueError(msg)
    ordered = tuple(sorted(points, key=lambda point: point.frequency))
    nodes = [(_coordinate(point.frequency, basis), point.closure_hours) for point in ordered]
    if any(right[0] <= left[0] for left, right in pairwise(nodes)):
        msg = "Duplicate or indistinguishable frequency coordinates"
        raise ValueError(msg)
    rare, rare_covered = _rare_tail(nodes[0], rare_tail_hours)
    frequent, frequent_covered = _frequent_tail(nodes[-1], frequent_zero_cutoff, basis)
    contributions = [_trapezoid(left, right, "observed") for left, right in pairwise(nodes)]
    if rare is not None:
        contributions.insert(0, rare)
    if frequent is not None:
        contributions.append(frequent)
    result = AnnualisationResult(
        basis,
        ordered,
        tuple(contributions),
        rare_tail_hours,
        frequent_zero_cutoff,
        rare_covered,
        frequent_covered,
        method_provenance,
    )
    # Force an overflow check even when the caller does not read the property.
    if not isfinite(result.integrated_hours_per_year):
        msg = "Annual closure integral is not finite"
        raise ValueError(msg)
    return result
