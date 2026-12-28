"""Synthetic checks against independently paired table rows."""

import json
from pathlib import Path

import pytest
from docx import Document

from ryan_library.cli.report_reconciliation import main
from ryan_library.functions import report_reconciliation as review

SAMPLES = Path(__file__).parents[1] / "fixtures" / "report-reconciliation"
MODEL = SAMPLES / "model.csv"
REPORT = SAMPLES / "report.csv"


def test_planted_differences() -> None:
    rows = review.reconcile(MODEL, REPORT)
    assert [(r.item, r.differences) for r in rows] == [
        ("P1", ()),
        ("P2", ("missing report",)),
        ("P3", ("missing model",)),
        ("Q1", ()),
        ("Q2", ("run_id", "aep_pct", "value", "unit")),
    ]
    assert rows[-1].model
    assert rows[-1].model.reference == "peaks.csv row 9"
    assert rows[-1].report
    assert rows[-1].report.reference == "Table 4 B"


def test_editable_tables(tmp_path: Path) -> None:
    output = tmp_path / "review.docx"
    rows = review.reconcile(MODEL, REPORT)
    review.write_review(rows, output)
    document = Document(str(output))
    assert [len(table.rows) for table in document.tables] == [3, 4]
    peaks, parameters = document.tables
    assert "23.8 m³/s" in peaks.cell(2, 1).text
    assert "23.5 L/s" in peaks.cell(2, 2).text
    assert "Table 4 B" in peaks.cell(2, 2).text
    assert peaks.cell(2, 3).text == "run_id, aep_pct, value, unit"
    assert parameters.cell(2, 2).text == "Missing"
    assert parameters.cell(3, 1).text == "Missing"
    original = output.read_bytes()
    with pytest.raises(FileExistsError):
        review.write_review(rows, output)
    assert output.read_bytes() == original
    with pytest.raises(ValueError):
        review.write_review(rows, tmp_path / "bad.csv")


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ("Q2", "Q1"),
        ("25.0", "NaN"),
        ("25.0", "inf"),
        ("25.0", "1234567890123456"),
        (",1,", ",0,"),
        (",1,", ",101,"),
        (",1,", ",,"),
        (",mm,", ",,"),
        ("North", " North"),
        ("item", "unknown"),
        ("R4,", "R4,extra,"),
        ("peak,", "bad,"),
    ],
)
def test_invalid_input(tmp_path: Path, old: str, new: str) -> None:
    broken = tmp_path / "bad.csv"
    broken.write_text(MODEL.read_text(encoding="utf-8").replace(old, new), encoding="utf-8")
    with pytest.raises(ValueError, match=r"bad\.csv"):
        review.reconcile(broken, REPORT)


def test_empty_and_self_comparison(tmp_path: Path) -> None:
    empty = tmp_path / "header.csv"
    empty.write_text(MODEL.read_text(encoding="utf-8").splitlines()[0], encoding="utf-8")
    with pytest.raises(ValueError, match="empty"):
        review.reconcile(MODEL, empty)
    with pytest.raises(ValueError, match="independent"):
        review.reconcile(MODEL, MODEL)


def test_context_mismatch_and_boundary(tmp_path: Path) -> None:
    other = tmp_path / "changed.csv"
    other.write_text(
        MODEL.read_text(encoding="utf-8").replace(
            "peak,North,Existing,R4,Peak flow,1,", "parameter,South,Future,R4,Discharge,100,"
        ),
        encoding="utf-8",
    )
    rows = review.reconcile(MODEL, other)
    assert rows[2].differences == ("kind", "location", "scenario", "quantity", "aep_pct")


def test_installed_review_cli(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    output = tmp_path / "review.docx"
    agreement = tmp_path / "report.csv"
    agreement.write_text(MODEL.read_text(encoding="utf-8").replace("peaks.csv row", "Table A row"), encoding="utf-8")
    assert main([str(MODEL), str(agreement)]) == 0
    assert all(not row["differences"] for row in json.loads(capsys.readouterr().out))
    args = [str(MODEL), str(REPORT), "--word", str(output)]
    assert main(args) == 1
    rows = json.loads(capsys.readouterr().out)
    assert [row["item"] for row in rows if row["differences"]] == ["P2", "P3", "Q2"]
    assert len(Document(str(output)).tables) == 2
    before = output.read_bytes()
    for invalid in (args, [str(tmp_path / "absent.csv"), str(REPORT)]):
        with pytest.raises(SystemExit) as error:
            main(invalid)
        assert error.value.code == 2
        captured = capsys.readouterr()
        assert not captured.out
        assert "error:" in captured.err
        assert output.read_bytes() == before


def _pair(tmp_path: Path, model_unit: str, model_value: str, report_unit: str, report_value: str) -> tuple[Path, Path]:
    model, report = tmp_path / "model.csv", tmp_path / "report.csv"
    header = MODEL.read_text(encoding="utf-8").splitlines()[0]
    context = "T1,parameter,North,Existing,R4,Example quantity,,"
    model.write_text(f"{header}\n{context}{model_value},{model_unit},source A\n", encoding="utf-8")
    report.write_text(f"{header}\n{context}{report_value},{report_unit},source B\n", encoding="utf-8")
    return model, report


@pytest.mark.parametrize(
    ("model_unit", "model_value", "report_unit", "report_value", "status", "differences"),
    [
        ("m", "1.2", "mm", "1200", "equivalent", ()),
        ("m³/s", "2.5", "L/s", "2500", "equivalent", ()),
        ("ha", "25", "km²", "0.25", "equivalent", ()),
        ("km2", "0.25", "km²", "0.25", "equivalent", ()),
        ("m", "1.2", "mm", "1300", "different_value", ("value",)),
        ("m³/s", "2.5", "m/s", "2.5", "conversion_refused", ("unit",)),
        ("mm/year", "1", "mm/h", "1", "conversion_refused", ("unit",)),
        ("m", "0", "m/s", "0", "conversion_refused", ("unit",)),
        ("unknown", "1", "unknown", "1", "unknown_unit", ("unit",)),
    ],
)
def test_unit_aware_comparison(
    tmp_path: Path,
    model_unit: str,
    model_value: str,
    report_unit: str,
    report_value: str,
    status: str,
    differences: tuple[str, ...],
) -> None:
    model, report = _pair(tmp_path, model_unit, model_value, report_unit, report_value)
    finding = review.reconcile(model, report, unit_aware=True)[0]
    assert finding.unit_comparison is not None
    assert finding.unit_comparison.status == status
    assert finding.differences == differences
    assert finding.model is not None
    assert finding.report is not None
    assert (finding.model.value, finding.model.unit, finding.model.reference) == (model_value, model_unit, "source A")
    assert (finding.report.value, finding.report.unit, finding.report.reference) == (
        report_value,
        report_unit,
        "source B",
    )
    if status == "equivalent":
        assert finding.unit_comparison.report_value_in_model_unit == float(model_value)
        assert finding.unit_comparison.effective_unit == model_unit
    assert review.reconcile(model, report)[0].unit_comparison is None


def test_unit_conversion_not_used_for_different_context(tmp_path: Path) -> None:
    model, report = _pair(tmp_path, "m", "1.2", "mm", "1200")
    report.write_text(
        report.read_text(encoding="utf-8").replace("Example quantity", "Other quantity"), encoding="utf-8"
    )
    finding = review.reconcile(model, report, unit_aware=True)[0]
    assert finding.differences == ("quantity", "value", "unit")
    assert finding.unit_comparison is None


def test_unit_aware_cli_and_word(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    model, report = _pair(tmp_path, "m", "1.2", "mm", "1200")
    assert main([str(model), str(report)]) == 1
    assert "unit_comparison" not in json.loads(capsys.readouterr().out)[0]
    output = tmp_path / "review.docx"
    assert main([str(model), str(report), "--unit-aware", "--word", str(output)]) == 0
    assert json.loads(capsys.readouterr().out)[0]["unit_comparison"]["status"] == "equivalent"
    document = Document(str(output))
    assert "Unit-aware comparisons" in document.paragraphs[2].text
    table = document.tables[0]
    assert "1200 mm" in table.cell(1, 2).text
    assert "Report in model unit: 1.2 m" in table.cell(1, 3).text
