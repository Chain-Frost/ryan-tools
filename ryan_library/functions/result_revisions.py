"""Read-only result revision comparison using the existing reviewed extract contract."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

from .report_reconciliation import Entry, reconcile


@dataclass(frozen=True)
class ResultChange:
    """Paired source records and both sets of report references for one item."""

    item: str
    previous: Entry | None
    current: Entry | None
    differences: tuple[str, ...]
    previous_links: tuple[str, ...]
    current_links: tuple[str, ...]


@dataclass(frozen=True)
class RevisionReview:
    """Changes and unresolved coverage across two labelled revisions."""

    previous_revision: str
    current_revision: str
    compared_items: int
    changes: tuple[ResultChange, ...]
    unmapped: tuple[tuple[str, str], ...]

    expected_items: tuple[str, ...] | None = None
    missing: tuple[tuple[str, str], ...] = ()
    unexpected: tuple[tuple[str, str], ...] = ()
    rows: tuple[ResultChange, ...] = ()

    @property
    def affected(self) -> dict[str, tuple[str, ...]]:
        """Map each affected deliverable reference to its changed result IDs."""
        impacts: dict[str, set[str]] = {}
        for change in self.changes:
            for link in change.previous_links + change.current_links:
                impacts.setdefault(link, set()).add(change.item)
        return {link: tuple(sorted(items)) for link, items in sorted(impacts.items())}


def _label(text: str) -> None:
    if type(text) is not str or not text or text != text.strip() or not text.isprintable():
        msg = f"expected a nonblank printable label without surrounding whitespace, got {text!r}"
        raise ValueError(msg)


def _checked_links(
    mapping: Mapping[str, tuple[str, ...]], known: set[str], revision: str
) -> dict[str, tuple[str, ...]]:
    links: dict[str, tuple[str, ...]] = {}
    for item, references in mapping.items():
        if item not in known:
            msg = f"{revision}: unknown item {item!r}"
            raise ValueError(msg)
        if type(references) is not tuple or not references:
            msg = f"{revision}: expected a nonempty tuple of references for {item}"
            raise ValueError(msg)
        for reference in references:
            _label(reference)
        if len(set(references)) != len(references):
            msg = f"{revision}: duplicate reference for {item}"
            raise ValueError(msg)
        links[item] = tuple(sorted(references))
    return links


def _plan(items: Iterable[str] | None) -> tuple[str, ...] | None:
    if items is None:
        return None
    if isinstance(items, str):
        msg = "expected_items must be a collection of item IDs"
        raise ValueError(msg)
    planned = tuple(items)
    for item in planned:
        _label(item)
    if not planned or len(set(planned)) != len(planned):
        msg = "expected_items must be nonempty and unique"
        raise ValueError(msg)
    return tuple(sorted(planned))


def compare_revisions(
    previous_csv: Path,
    current_csv: Path,
    *,
    previous_revision: str,
    current_revision: str,
    previous_links: Mapping[str, tuple[str, ...]],
    current_links: Mapping[str, tuple[str, ...]],
    expected_items: Iterable[str] | None = None,
) -> RevisionReview:
    """Trace reviewed peak and parameter changes to tables, figures and other references.

    Use stable item IDs and explicit references for each revision. Missing mappings
    remain visible even for unchanged items. Pass the independent set of IDs
    required in both revisions to check missing and unexpected IDs per side.
    Without a plan coverage is unknown. compared_items counts the observed union.
    Results never imply design acceptance.
    """
    _label(previous_revision)
    _label(current_revision)
    if previous_revision == current_revision:
        msg = "distinct revision labels required"
        raise ValueError(msg)
    plan = _plan(expected_items)
    findings = reconcile(previous_csv, current_csv)
    before = {row.item for row in findings if row.model is not None}
    after = {row.item for row in findings if row.report is not None}
    old = _checked_links(previous_links, before, previous_revision)
    new = _checked_links(current_links, after, current_revision)
    unmapped = tuple(
        (revision, item)
        for revision, missing in ((previous_revision, before - old.keys()), (current_revision, after - new.keys()))
        for item in sorted(missing)
    )
    rows: list[ResultChange] = []
    for row in findings:
        left, right = old.get(row.item, ()), new.get(row.item, ())
        if row.model is None:
            fields = ("added",)
        elif row.report is None:
            fields = ("removed",)
        else:
            fields = row.differences
            if row.model.reference != row.report.reference:
                fields += ("reference",)
            if left != right:
                fields += ("deliverables" if left and right else "mapping coverage",)
        rows.append(ResultChange(row.item, row.model, row.report, fields, left, right))
    missing: list[tuple[str, str]] = []
    unexpected: list[tuple[str, str]] = []
    if plan is not None:
        planned = set(plan)
        for revision, observed in ((previous_revision, before), (current_revision, after)):
            missing.extend((revision, item) for item in sorted(planned - observed))
            unexpected.extend((revision, item) for item in sorted(observed - planned))
    return RevisionReview(
        previous_revision,
        current_revision,
        len(findings),
        tuple(row for row in rows if row.differences),
        unmapped,
        plan,
        tuple(missing),
        tuple(unexpected),
        tuple(rows),
    )
