"""Independent synthetic revisions of a peak register and report links."""

from importlib import import_module
from pathlib import Path

import pytest

from ryan_library.functions import dependency_revisions as deps
from ryan_library.functions.engineering_review import revision_tables, write_review_workbook
from ryan_library.functions.result_revisions import RevisionReview, compare_revisions

HEADER = "item,kind,location,scenario,run_id,quantity,aep_pct,value,unit,reference\n"


def _csv(path: Path, *rows: str) -> Path:
    path.write_text(HEADER + "\n".join(rows) + "\n", encoding="utf-8")
    return path


def _peak(item: str, run: str = "TP1", value: str = "15", unit: str = "m3/s", source: str = "row 1") -> str:
    return f"{item},peak,A,existing,{run},Q,1,{value},{unit},{source}"


def _compare(
    old: Path, new: Path, before: dict[str, tuple[str, ...]], after: dict[str, tuple[str, ...]], revision: str = "B"
) -> RevisionReview:
    return compare_revisions(
        old, new, previous_revision="A", current_revision=revision, previous_links=before, current_links=after
    )


def test_trace_changes_across_revisions(tmp_path: Path) -> None:
    old = _csv(tmp_path / "a.csv", _peak("S"), _peak("R"), _peak("U"), _peak("G"))
    new = _csv(
        tmp_path / "b.csv",
        _peak("U", value="15000", unit="L/s"),
        _peak("G", run="TP2"),
        _peak("N"),
        _peak("S", value="15.00"),
    )
    before = {"S": ("Table 2", "Fig 1"), "R": ("Old figure",), "U": ("Table 1",), "G": ("Table 1",)}
    after = {"G": ("Table 1", "Summary"), "U": ("Table 1",), "N": ("New figure",), "S": ("Fig 1", "Table 2")}
    review = _compare(old, new, before, after)
    assert review.compared_items == 5
    assert review.unmapped == ()
    assert [(x.item, x.differences) for x in review.changes] == [
        ("G", ("run_id", "deliverables")),
        ("N", ("added",)),
        ("R", ("removed",)),
        ("U", ("value", "unit")),
    ]
    assert review.affected == {"Old figure": ("R",), "New figure": ("N",), "Summary": ("G",), "Table 1": ("G", "U")}
    assert review.changes[1].previous is None
    assert review.changes[2].current is None
    assert review.changes[3].previous
    assert review.changes[3].previous.unit == "m3/s"
    assert review.changes[3].current
    assert review.changes[3].current.unit == "L/s"


def test_links_and_provenance_alone_trigger_review(tmp_path: Path) -> None:
    old = _csv(tmp_path / "a.csv", _peak("F"), _peak("P"))
    new = _csv(tmp_path / "b.csv", _peak("P", source="row 2"), _peak("F"))
    result = _compare(old, new, {"F": ("Fig 1",), "P": ("Table 1",)}, {"F": ("Fig 2",), "P": ("Table 1",)})
    assert [c.differences for c in result.changes] == [("deliverables",), ("reference",)]
    assert result.affected == {"Fig 1": ("F",), "Fig 2": ("F",), "Table 1": ("P",)}


def test_missing_coverage_includes_unchanged_items(tmp_path: Path) -> None:
    old = _csv(tmp_path / "a.csv", _peak("A"), _peak("B"))
    new = _csv(tmp_path / "b.csv", _peak("B"), _peak("A"))
    result = _compare(old, new, {"A": ("Table 1",)}, {})
    assert result.unmapped == (("A", "B"), ("B", "A"), ("B", "B"))
    assert result.changes[0].differences == ("mapping coverage",)
    assert result.affected == {"Table 1": ("A",)}


@pytest.mark.parametrize("links", [{"X": ("F",)}, {"A": ()}, {"A": ("F", "F")}, {"A": (" ",)}])
def test_reject_bad_links(tmp_path: Path, links: dict[str, tuple[str, ...]]) -> None:
    with pytest.raises(ValueError):
        _compare(_csv(tmp_path / "a.csv", _peak("A")), _csv(tmp_path / "b.csv", _peak("B")), links, {})


@pytest.mark.parametrize("revision", ["A", "", " B"])
def test_reject_bad_revision(tmp_path: Path, revision: str) -> None:
    with pytest.raises(ValueError):
        _compare(tmp_path / "a.csv", tmp_path / "b.csv", {}, {}, revision)


def test_reuse_extract_validation(tmp_path: Path) -> None:
    old = _csv(tmp_path / "a.csv", _peak("A"))
    with pytest.raises(ValueError, match="duplicate"):
        _compare(old, _csv(tmp_path / "b.csv", _peak("A"), _peak("A")), {}, {})
    with pytest.raises(ValueError, match="independent"):
        _compare(old, old, {}, {})


@pytest.mark.parametrize("plan", [(), ("A", "A"), (" A",), "AB"])
def test_invalid_roster(tmp_path: Path, plan: tuple[str, ...] | str) -> None:
    with pytest.raises(ValueError):
        compare_revisions(
            tmp_path / "a",
            tmp_path / "b",
            previous_revision="A",
            current_revision="B",
            previous_links={},
            current_links={},
            expected_items=plan,
        )


def test_coverage_is_separate_from_change_and_mapping(tmp_path: Path) -> None:
    old = _csv(tmp_path / "a", _peak("A"), _peak("X"))
    new = _csv(tmp_path / "b", _peak("X"), _peak("B"))
    result = compare_revisions(
        old,
        new,
        previous_revision="A",
        current_revision="B",
        previous_links={},
        current_links={},
        expected_items=iter(["B", "A", "C"]),
    )
    assert result.expected_items == ("A", "B", "C")
    assert result.missing == (("A", "B"), ("A", "C"), ("B", "A"), ("B", "C"))
    assert result.unexpected == (("A", "X"), ("B", "X"))
    assert len(result.unmapped) == 4
    assert result.compared_items == 3
    assert [row.item for row in result.changes] == ["A", "B"]
    unchecked = _compare(old, new, {}, {})
    assert unchecked.expected_items is None
    assert set(revision_tables(results=unchecked)["Result revisions"]["coverage"]) == {"Unchecked"}


def test_verified_revision_workbook(tmp_path: Path) -> None:
    rain = deps.Role("design", "rain")
    record = deps.Record(role=rain, source="rain.csv", sha256="ab" * 32, active=False, evidence_ref="A/1")
    inputs = deps.compare_revisions(baseline="A", candidate="B", expected=[rain], before=[record], after=[])
    old = _csv(tmp_path / "a", _peak("Q", value="15.00"))
    new = _csv(tmp_path / "b", _peak("Q", run="TP2"))
    results = compare_revisions(
        old,
        new,
        previous_revision="A",
        current_revision="B",
        previous_links={"Q": ("=figure", "Table 1")},
        current_links={"Q": ("Table 1",)},
        expected_items=["Q", "Z"],
    )
    tables = revision_tables(dependencies=inputs, results=results)
    target = tmp_path / "review.xlsx"
    write_review_workbook(target, tables)
    book = import_module("openpyxl").load_workbook(target)
    try:
        assert book.sheetnames == ["Dependency revisions", "Result revisions", "data-dictionary"]
        roles = book["Dependency revisions"]
        assert roles["I2"].value is False
        assert roles["I3"].value is None
        assert roles["F3"].value == "candidate:record"
        sheet = book["Result revisions"]
        assert sheet.max_row == 6
        assert sheet["G2"].data_type == "s"
        assert sheet["G2"].value == "=figure"
        assert sheet["N2"].value == "15.00"
        assert sheet["K4"].value == "TP2"
        assert sheet["E4"].value == "run_id, deliverables"
        assert sheet["D5"].value == "Missing"
        assert sheet["D6"].value == "Missing"
        assert sheet["F6"].value == "No record"
    finally:
        book.close()
    with pytest.raises(FileExistsError):
        write_review_workbook(target, tables)
    with pytest.raises(ValueError, match="labels"):
        revision_tables(dependencies=inputs, results=_compare(old, new, {}, {}, revision="C"))
    with pytest.raises(ValueError, match="at least"):
        revision_tables()
