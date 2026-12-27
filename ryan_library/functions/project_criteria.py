"""Compare reviewed project scalars with explicit case schedules, without hydraulic calculations."""

from collections.abc import Sequence
from dataclasses import dataclass
from math import isfinite
from typing import Literal

from .hydrology.units import Quantity

Status = Literal["pass", "fail", "unverified"]


def _label(value: object, field: str) -> None:
    if not isinstance(value, str) or not value or value != value.strip():
        msg = f"{field} requires non-blank text without surrounding whitespace"
        raise ValueError(msg)


def _number(value: object, field: str) -> None:
    if type(value) is not int and not (isinstance(value, float) and isfinite(value)):
        msg = f"{field} requires a finite number"
        raise ValueError(msg)


@dataclass(frozen=True, slots=True, kw_only=True)
class Criterion:
    """A project rule for one asset, one scalar and an explicit population of run IDs."""

    rule_id: str
    asset: str
    metric: str
    unit: str
    operator: Literal["<=", ">=", "<", ">"]
    limit: float
    clause: str
    cases: tuple[str, ...]

    def __post_init__(self) -> None:
        for field in ("rule_id", "asset", "metric", "unit", "clause"):
            _label(getattr(self, field), field)
        if self.operator not in ("<=", ">=", "<", ">"):
            msg = "unsupported operator"
            raise ValueError(msg)
        _number(self.limit, "limit")
        _check_cases(self.cases)


def _check_cases(cases: Sequence[str]) -> None:
    if not isinstance(cases, tuple) or not cases:
        msg = "cases must be a non-empty tuple of run IDs"
        raise ValueError(msg)
    for case in cases:
        _label(case, "case")
    if len(set(cases)) != len(cases):
        msg = "duplicate case"
        raise ValueError(msg)


@dataclass(frozen=True, slots=True, kw_only=True)
class Observation:
    """One scalar. Supply None for a failed result or a missing evidence reference."""

    asset: str
    metric: str
    case: str
    unit: str
    value: float | None
    source: str | None

    def __post_init__(self) -> None:
        for field in ("asset", "metric", "case", "unit"):
            _label(getattr(self, field), field)
        if self.value is not None:
            _number(self.value, "value")
        if self.source is not None:
            _label(self.source, "source")


@dataclass(frozen=True, slots=True)
class CaseCheck:
    case: str
    observation: Observation | None
    status: Status
    reason: str


@dataclass(frozen=True, slots=True)
class Assessment:
    """Failure takes precedence over gaps. Only complete evidence can establish governing cases."""

    criterion: Criterion
    checks: tuple[CaseCheck, ...]
    status: Status
    unverified_cases: tuple[str, ...]
    governing_cases: tuple[str, ...]


def _same_scale(source: str, target: str) -> bool:
    # Preserve existing project-specific labels; accept registered spelling aliases only.
    return source == target or Quantity(1, source).matches_unit(target)


def _compare(rule: Criterion, case: str, observation: Observation | None) -> CaseCheck:
    if observation is None:
        return CaseCheck(case, None, "unverified", "missing observation")
    if not _same_scale(observation.unit, rule.unit):
        msg = f"{rule.rule_id}/{case}: expected {rule.unit}, received {observation.unit}"
        raise ValueError(msg)
    if observation.value is None:
        return CaseCheck(case, observation, "unverified", "unresolved value")
    if observation.source is None:
        return CaseCheck(case, observation, "unverified", "missing source")
    value = observation.value
    passed = {
        "<=": value <= rule.limit,
        ">=": value >= rule.limit,
        "<": value < rule.limit,
        ">": value > rule.limit,
    }[rule.operator]
    return CaseCheck(
        case, observation, "pass" if passed else "fail", "met criterion" if passed else "breached criterion"
    )


def assess_project(criteria: Sequence[Criterion], observations: Sequence[Observation]) -> tuple[Assessment, ...]:
    """Assess planned cases, accepting equivalent same-scale unit labels.

    Distinct scales require explicit upstream conversion. Preserve original observation labels.
    """
    if not criteria:
        msg = "empty criteria schedule"
        raise ValueError(msg)
    if len({rule.rule_id for rule in criteria}) != len(criteria):
        msg = "duplicate rule_id"
        raise ValueError(msg)

    planned: dict[tuple[str, str, str], str] = {}
    for rule in criteria:
        for case in rule.cases:
            key = (rule.asset, rule.metric, case)
            if not _same_scale(planned.setdefault(key, rule.unit), rule.unit):
                msg = f"inconsistent planned units for {key}"
                raise ValueError(msg)

    indexed = _index_observations(observations, planned)
    results: list[Assessment] = []
    for rule in criteria:
        checks = tuple(_compare(rule, case, indexed.get((rule.asset, rule.metric, case))) for case in rule.cases)
        gaps = tuple(row.case for row in checks if row.status == "unverified")
        failed = any(row.status == "fail" for row in checks)
        governing: tuple[str, ...] = ()
        if not gaps:
            values = {
                row.case: row.observation.value
                for row in checks
                if row.observation is not None and row.observation.value is not None
            }
            extreme = max(values.values()) if rule.operator.startswith("<") else min(values.values())
            governing = tuple(case for case, value in values.items() if value == extreme)
        status: Status = "fail" if failed else "unverified" if gaps else "pass"
        results.append(Assessment(rule, checks, status, gaps, governing))
    return tuple(results)


def _index_observations(
    observations: Sequence[Observation], planned: dict[tuple[str, str, str], str]
) -> dict[tuple[str, str, str], Observation]:
    indexed: dict[tuple[str, str, str], Observation] = {}
    for item in observations:
        key = (item.asset, item.metric, item.case)
        if key not in planned:
            msg = f"unplanned observation {key}"
            raise ValueError(msg)
        if key in indexed:
            msg = f"duplicate observation {key}"
            raise ValueError(msg)
        indexed[key] = item

    return indexed
