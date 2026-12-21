"""Compare reviewed dependency evidence for two revisions without opening model files."""

import re
from collections.abc import Iterable
from dataclasses import dataclass


def _label(value: object, field: str) -> None:
    if not isinstance(value, str) or not value or value.strip() != value:
        msg = f"{field} must be non-empty text without surrounding whitespace"
        raise ValueError(msg)


@dataclass(frozen=True, order=True, slots=True)
class Role:
    """A stable logical run and dependency, independent of filenames and revision IDs."""

    run: str
    dependency: str

    def __post_init__(self) -> None:
        _label(self.run, "run")
        _label(self.dependency, "dependency")


def _check_role(value: object) -> None:
    if not isinstance(value, Role):
        msg = "expected a Role with a run and dependency"
        raise ValueError(msg)


@dataclass(frozen=True, slots=True, kw_only=True)
class Record:
    """One reviewed role. Use None for any field the review could not establish."""

    role: Role
    source: str | None
    sha256: str | None
    active: bool | None
    evidence_ref: str | None

    def __post_init__(self) -> None:
        _check_role(self.role)
        if self.source is not None:
            _label(self.source, "source")
        if self.evidence_ref is not None:
            _label(self.evidence_ref, "evidence_ref")
        if self.sha256 is not None:
            _label(self.sha256, "sha256")
            if not re.fullmatch(r"[0-9a-fA-F]{64}", self.sha256):
                msg = "sha256 must contain 64 hexadecimal digits"
                raise ValueError(msg)
            if self.source is None:
                msg = "sha256 requires a source"
                raise ValueError(msg)
        if self.active is not None and type(self.active) is not bool:
            msg = "active must be True, False or None"
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class Difference:
    """Reported field differences, including unverified observations. Always inspect gaps."""

    role: Role
    before: Record | None
    after: Record | None
    changes: tuple[str, ...]
    gaps: tuple[str, ...]

    @property
    def matches(self) -> bool:
        """Only a complete comparison of these fields can match."""
        return not self.changes and not self.gaps


@dataclass(frozen=True, slots=True)
class RevisionReview:
    baseline: str
    candidate: str
    rows: tuple[Difference, ...]


def _index(records: Iterable[Record], revision: str) -> dict[Role, Record]:
    indexed: dict[Role, Record] = {}
    for row in records:
        if row.role in indexed:
            msg = f"duplicate role in {revision}: {row.role}"
            raise ValueError(msg)
        indexed[row.role] = row
    return indexed


def _gaps(side: str, row: Record | None) -> list[str]:
    if row is None:
        return [f"{side}:record"]
    return [
        f"{side}:{field}" for field in ("source", "sha256", "active", "evidence_ref") if getattr(row, field) is None
    ]


def _changes(old: Record | None, new: Record | None) -> tuple[str, ...]:
    if old is None:
        return () if new is None else ("candidate_only",)
    if new is None:
        return ("baseline_only",)
    changes: list[str] = []
    if old.source is not None and new.source is not None and old.source != new.source:
        changes.append("source_changed")
    if old.sha256 is not None and new.sha256 is not None and old.sha256.lower() != new.sha256.lower():
        changes.append("content_changed")
    if old.active is not None and new.active is not None and old.active != new.active:
        changes.append("activated" if new.active else "deactivated")
    return tuple(changes)


def compare_revisions(
    *,
    baseline: str,
    candidate: str,
    expected: Iterable[Role],
    before: Iterable[Record],
    after: Iterable[Record],
) -> RevisionReview:
    """Compare the union of both inventories and the independent expected roster in stable order."""
    _label(baseline, "baseline")
    _label(candidate, "candidate")
    if baseline == candidate:
        msg = "distinct revision IDs required"
        raise ValueError(msg)
    roster: set[Role] = set()
    for role in expected:
        _check_role(role)
        if role in roster:
            msg = f"duplicate expected role: {role}"
            raise ValueError(msg)
        roster.add(role)
    if not roster:
        msg = "expected roster must not be empty"
        raise ValueError(msg)
    left, right = _index(before, baseline), _index(after, candidate)
    rows: list[Difference] = []
    for key in sorted(roster | left.keys() | right.keys()):
        old, new = left.get(key), right.get(key)
        gaps = _gaps("baseline", old) + _gaps("candidate", new)
        if key not in roster:
            gaps.append("outside_roster")
        rows.append(Difference(key, old, new, _changes(old, new), tuple(gaps)))
    return RevisionReview(baseline, candidate, tuple(rows))
