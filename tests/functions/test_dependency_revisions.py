"""Invented roles, synthetic digest tokens and independent expected change lists."""

from dataclasses import replace

import pytest

from ryan_library.functions.dependency_revisions import Record, Role, compare_revisions

RAIN = Role("design", "rain")
ROW = Record(role=RAIN, source="rain.csv", sha256="ab" * 32, active=True, evidence_ref="A/ledger/7")


def test_independent_fields_and_deterministic_order() -> None:
    inactive = replace(ROW, role=Role("base", "rain"), active=False)
    road = replace(ROW, role=Role("design", "road"), source="crest")
    other = replace(ROW, role=Role("base", "road"), source="roughness")
    before = [ROW, inactive, road, other]
    after = [
        replace(inactive, sha256="AB" * 32, evidence_ref="B/ledger/1"),
        replace(other, source="new/roughness"),
        replace(road, sha256="c" * 64),
        replace(ROW, source="other", sha256="d" * 64, active=False),
    ]
    roster = [item.role for item in before]
    review = compare_revisions(baseline="A", candidate="B", expected=roster, before=before, after=after)
    assert review == compare_revisions(
        baseline="A", candidate="B", expected=reversed(roster), before=reversed(before), after=reversed(after)
    )
    assert (review.baseline, review.candidate) == ("A", "B")
    assert [row.role for row in review.rows] == [inactive.role, other.role, RAIN, road.role]
    assert [row.changes for row in review.rows] == [
        (),
        ("source_changed",),
        ("source_changed", "content_changed", "deactivated"),
        ("content_changed",),
    ]
    assert [row.matches for row in review.rows] == [True, False, False, False]
    assert review.rows[0].before == inactive
    assert review.rows[0].after == after[0]
    assert all(not row.gaps for row in review.rows)


def test_gaps_do_not_hide_independently_supported_changes() -> None:
    baseline = replace(ROW, active=False)
    current = replace(ROW, source=None, sha256=None)
    row = compare_revisions(baseline="A", candidate="B", expected=[RAIN], before=[baseline], after=[current]).rows[0]
    assert row.changes == ("activated",)
    assert row.gaps == ("candidate:source", "candidate:sha256")
    assert not row.matches
    row = compare_revisions(
        baseline="A",
        candidate="B",
        expected=[RAIN],
        before=[replace(ROW, active=None)],
        after=[replace(ROW, sha256="0" * 64, evidence_ref=None)],
    ).rows[0]
    assert row.changes == ("content_changed",)
    assert row.gaps == ("baseline:active", "candidate:evidence_ref")
    assert not row.matches


def test_union_retains_one_sided_and_entirely_absent_roles() -> None:
    a, b, c, d = (Role("one", key) for key in "abcd")
    rows = compare_revisions(
        baseline="A",
        candidate="B",
        expected=[a, b, c],
        before=[replace(ROW, role=a), replace(ROW, role=d)],
        after=[replace(ROW, role=b), replace(ROW, role=d)],
    ).rows
    assert [(row.role, row.changes, row.gaps) for row in rows] == [
        (a, ("baseline_only",), ("candidate:record",)),
        (b, ("candidate_only",), ("baseline:record",)),
        (c, (), ("baseline:record", "candidate:record")),
        (d, (), ("outside_roster",)),
    ]
    assert not any(row.matches for row in rows)


def test_invalid_inputs_do_not_collapse_identities() -> None:
    with pytest.raises(ValueError, match="distinct"):
        compare_revisions(baseline="A", candidate="A", expected=[RAIN], before=[], after=[])
    with pytest.raises(ValueError, match="empty"):
        compare_revisions(baseline="A", candidate="B", expected=[], before=[], after=[])
    with pytest.raises(ValueError, match="duplicate expected"):
        compare_revisions(baseline="A", candidate="B", expected=[RAIN, RAIN], before=[], after=[])
    with pytest.raises(ValueError, match="duplicate role in B"):
        compare_revisions(baseline="A", candidate="B", expected=[RAIN], before=[], after=[ROW, ROW])
    with pytest.raises(ValueError, match="dependency"):
        Role("one", " rain")
    with pytest.raises(ValueError, match="Role"):
        replace(ROW, role="rain")
    with pytest.raises(ValueError, match="evidence_ref"):
        replace(ROW, evidence_ref=" ")
    with pytest.raises(ValueError, match="active"):
        replace(ROW, active=1)
    with pytest.raises(ValueError, match="source"):
        replace(ROW, source=None)


@pytest.mark.parametrize("bad", ["x" * 64, "ab" * 31, "ab" * 33, " "])
def test_invalid_digest(bad: str) -> None:
    with pytest.raises(ValueError, match="sha256"):
        replace(ROW, sha256=bad)


def test_unreferenced_differences_stay_visible_without_becoming_verified() -> None:
    after = replace(ROW, source="substitute.csv", sha256="12" * 32, active=False, evidence_ref=None)
    row = compare_revisions(baseline="A", candidate="B", expected=[RAIN], before=[ROW], after=[after]).rows[0]
    assert row.changes == ("source_changed", "content_changed", "deactivated")
    assert row.gaps == ("candidate:evidence_ref",)
    assert not row.matches
