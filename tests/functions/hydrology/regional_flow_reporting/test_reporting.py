"""Independent literal benchmarks plus artifact parity, schema and publication failures."""

import csv
import hashlib
import json
import os
import shutil
from dataclasses import replace
from importlib import import_module
from importlib.metadata import version
from importlib.util import find_spec
from pathlib import Path
from typing import Any

import pytest

from ryan_library.functions.hydrology.regional_flow_reporting import excel
from ryan_library.functions.hydrology.regional_flow_reporting.presentation import design_report
from ryan_library.functions.hydrology.regional_flow_reporting.report import Report, Sheet, prepare

FIXTURE = Path(__file__).resolve().parents[3] / "fixtures" / "regional-flow-reporting"
RUN = FIXTURE / "run"
COMPARISON = FIXTURE / "comparison"


def sheet(report: Report, name: str) -> Sheet:
    return next(tab for tab in report.sheets if tab.name == name)


def records(report: Report, name: str) -> list[dict[str, Any]]:
    tab = sheet(report, name)
    return [dict(zip(tab.columns, row, strict=True)) for row in tab.rows]


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def clone(tmp_path: Path) -> Path:
    return shutil.copytree(RUN, tmp_path / "run")


def edit_manifest(path: Path, manifest: dict[str, Any]) -> None:
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")


def mutate_csv(
    run: Path, filename: str, field: str, value: str, *, row: int = 0, manifest_name: str = "run_manifest.json"
) -> None:
    path = run / filename
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        fields = reader.fieldnames
        rows = list(reader)
    assert fields is not None
    rows[row][field] = value
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    mp = run / manifest_name
    manifest = json.loads(mp.read_text(encoding="utf-8"))
    manifest["outputs"][filename] = digest(path)
    edit_manifest(mp, manifest)


def test_independent_snapshot_controls() -> None:
    report = prepare(RUN, COMPARISON)
    assert report.status_counts == {
        "CALCULATED_REVIEW": 12,
        "EXTERNAL_RESULT_REVIEW": 2,
        "RFFE_NOT_IMPORTED": 16,
        "OUTSIDE_SAMPLE": 12,
        "UNSUITABLE_REGION": 12,
        "MISSING_INPUT": 12,
        "RFFE_INPUT_UNAVAILABLE": 6,
    }
    assert len(records(report, "Flows")) == 72
    assert len(records(report, "Catchments")) == 4
    assert len(records(report, "Optional RFFP Max")) == 24
    flows = records(report, "Flows")
    first = flows[0]
    assert first["source_csv_record"] == 1
    assert first["flow_m3s"] == pytest.approx(190.59110744764916, rel=1e-14)
    assert first["source_ari_years"] == 2
    assert first["nominal_aep_percent"] == 50
    assert first["aep_percent"] == pytest.approx(39.346934028736655, rel=1e-14)
    rffe = next(r for r in flows if r["status"] == "EXTERNAL_RESULT_REVIEW")
    assert rffe["source_ari_years"] is None
    assert rffe["aep_percent"] == 50
    assert rffe["flow_m3s"] == pytest.approx(123.456789012345, rel=1e-14)
    assert rffe["lower_m3s"] == pytest.approx(61.7283945061725, rel=1e-14)
    assert rffe["upper_m3s"] == pytest.approx(246.91357802469, rel=1e-14)
    assert not any(r["flow_m3s"] is not None for r in flows if r["catchment_id"] == "NO_RESULT")
    assert sum(r["flow_m3s"] is not None for r in flows) == 14
    maximum = records(report, "Optional RFFP Max")[0]
    assert maximum["combined_flow_m3s"] == pytest.approx(190.59110744764916, rel=1e-14)
    assert maximum["controlling_method"] == "FLAVELL_PILBARA_2000"
    assert sum(r["combined_flow_m3s"] is None for r in records(report, "Optional RFFP Max")) == 18
    traces = records(report, "Calculation Trace")
    coefficient = next(
        r for r in traces if r["source_trace_record"] == 1 and r["json_pointer"] == "/intermediate/eq_1/coefficient"
    )
    assert coefficient["value"] == pytest.approx(1.72e-64, rel=1e-14, abs=0.0)


def test_every_flow_and_summary_matches_source() -> None:
    report = prepare(RUN)
    assert "Optional RFFP Max" not in [s.name for s in report.sheets]
    with (RUN / "flow_comparison.csv").open(encoding="utf-8-sig", newline="") as stream:
        original = list(csv.DictReader(stream))
    numeric = {"source_ari_years", "nominal_aep_percent", "aep_percent", "flow_m3s", "lower_m3s", "upper_m3s"}
    for n, (actual, expected) in enumerate(zip(records(report, "Flows"), original, strict=True), 1):
        assert actual.pop("source_csv_record") == n
        for name, value in expected.items():
            if not value:
                assert actual[name] is None
            elif name in numeric:
                assert actual[name] == float(value)
            else:
                assert actual[name] == value
    for tab, suffix, events in (
        ("Flavell Summary", "source_ARI_yr", (2, 5, 10, 20, 50, 100)),
        ("RFFE Summary", "annual_AEP_pct", (50, 20, 10, 5, 2, 1)),
    ):
        for row in records(report, tab):
            pointers = [int(n) for n in row["flow_csv_records"].split(", ")]
            for event, pointer in zip(events, pointers, strict=True):
                source = original[pointer - 1]
                assert source["catchment_id"] == row["catchment_id"]
                assert source["method"] == row["method"]
                assert row[f"Q_{event}_{suffix}_m3s"] == (float(source["flow_m3s"]) if source["flow_m3s"] else None)
                assert row[f"status_{event}_{suffix}"] == source["status"]


def test_compact_summary_and_preserved_audit_fields() -> None:
    report = prepare(RUN, COMPARISON)
    assert [tab.name for tab in report.sheets][:4] == ["Flavell Summary", "RFFE Summary", "Review", "Catchments"]
    summary = sheet(report, "Flavell Summary")
    shown, visible = excel.presentation(summary)
    assert visible == 9
    assert excel.expected_rows(shown)[0][:visible] == (
        "Catchment",
        "Method",
        "1 in 2 years",
        "1 in 5 years",
        "1 in 10 years",
        "1 in 20 years",
        "1 in 50 years",
        "1 in 100 years",
        "Review",
    )
    assert len(summary.rows) == 12  # Four catchments, two methods plus optional diagnostic comparison.
    rows = records(report, "Flavell Summary")
    optional = [r for r in rows if r["method"] == "PILBARA_RFFP_WORKBOOK_MAX"]
    comparison = records(report, "Optional RFFP Max")
    for row in optional:
        assert row["source_table"] == "Optional RFFP Max"
        pointers = [int(n) for n in row["flow_csv_records"].split(", ")]
        for ari, pointer in zip((2, 5, 10, 20, 50, 100), pointers, strict=True):
            source = comparison[pointer - 1]
            assert source["catchment_id"] == row["catchment_id"]
            assert source["source_ari_years"] == ari
            assert row[f"Q_{ari}_source_ARI_yr_m3s"] == source["combined_flow_m3s"]
            assert row[f"status_{ari}_source_ARI_yr"] == source["comparison_status"]
    assert "Diagnostic only" in optional[0]["summary_review"]
    assert "No results" in optional[-1]["summary_review"]
    rffe, rffe_visible = excel.presentation(sheet(report, "RFFE Summary"))
    assert excel.expected_rows(rffe)[0][:rffe_visible] == (
        "Catchment",
        "Method",
        "1 in 2 years",
        "1 in 5 years",
        "1 in 10 years",
        "1 in 20 years",
        "1 in 50 years",
        "1 in 100 years",
        "Review",
    )
    assert "2/6 available" in records(report, "RFFE Summary")[0]["summary_review"]
    assert all("_" not in str(h) for tab in report.sheets for h in excel.expected_rows(excel.presentation(tab)[0])[0])
    for original in report.sheets:
        display, _ = excel.presentation(original)
        # Every unaltered source field (including codes and pointers) survives in the workbook model.
        for before, after in zip(original.rows, display.rows, strict=True):
            mapped = dict(zip(display.columns, after, strict=True))
            assert tuple(mapped[k] for k in original.columns) == before


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("flow_m3s", "0", "non-positive"),
        ("flow_m3s", "NaN", "non-finite"),
        ("flow_m3s", "", "flow/status"),
        ("flow_m3s", "42", "flow/trace"),
        ("source_ari_years", "3", "event basis"),
        ("aep_percent", "50", "nominal"),
        ("method", "UNKNOWN", "unknown catchment"),
        ("source", "", "event basis/source"),
        ("lower_m3s", "100", "uncertainty bounds"),
    ],
)
def test_invalid_rehashed_flow(tmp_path: Path, field: str, value: str, message: str) -> None:
    run = clone(tmp_path)
    mutate_csv(run, "flow_comparison.csv", field, value)
    with pytest.raises(ValueError, match=message):
        prepare(run)


def test_missing_artifact_and_tamper(tmp_path: Path) -> None:
    run = clone(tmp_path)
    (run / "flow_comparison.csv").write_bytes(b"tampered")
    with pytest.raises(ValueError, match="hash mismatch"):
        prepare(run)
    (run / "flow_comparison.csv").unlink()
    with pytest.raises(FileNotFoundError):
        prepare(run)


@pytest.mark.parametrize(
    ("key", "value"), [("workflow_version", "0.2"), ("rows", 71), ("catchments", 5), ("status_counts", {})]
)
def test_manifest_schema_and_counts(tmp_path: Path, key: str, value: Any) -> None:
    run = clone(tmp_path)
    path = run / "run_manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest[key] = value
    edit_manifest(path, manifest)
    with pytest.raises(ValueError):
        prepare(run)


def test_wrong_comparison_run(tmp_path: Path) -> None:
    run = clone(tmp_path)
    manifest = run / "run_manifest.json"
    manifest.write_bytes(manifest.read_bytes() + b"\n")
    with pytest.raises(ValueError, match="mismatched comparison"):
        prepare(run, COMPARISON)


def test_comparison_child_pointer(tmp_path: Path) -> None:
    comp = shutil.copytree(COMPARISON, tmp_path / "comparison")
    mutate_csv(comp, "pilbara_rffp_comparison.csv", "source_row_2000", "2", manifest_name="comparison_manifest.json")
    with pytest.raises(ValueError, match="child pointer"):
        prepare(RUN, comp)


def test_unsupported_csv_schema(tmp_path: Path) -> None:
    run = clone(tmp_path)
    path = run / "catchments.csv"
    path.write_bytes(path.read_bytes().replace(b"region_evidence", b"unsupported_version", 1))
    manifest_path = run / "run_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["outputs"]["catchments.csv"] = digest(path)
    edit_manifest(manifest_path, manifest)
    with pytest.raises(ValueError, match="unsupported CSV schema"):
        prepare(run)


def test_output_safety_without_writer(tmp_path: Path) -> None:
    run = clone(tmp_path)
    with pytest.raises(ValueError, match="outside"):
        excel.export(run, run / "child")
    existing = tmp_path / "existing"
    existing.mkdir()
    marker = existing / "untouched"
    marker.write_bytes(b"expected")
    with pytest.raises(FileExistsError):
        excel.export(run, existing)
    assert marker.read_bytes() == b"expected"
    (run / "flow_comparison.csv").write_bytes(b"bad")
    target = tmp_path / "bad-report"
    with pytest.raises(ValueError, match="hash mismatch"):
        excel.export(run, target)
    assert not target.exists()


def test_optional_writer_missing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def unavailable(name: str) -> Any:
        raise ImportError(name)

    monkeypatch.setattr(excel, "import_module", unavailable)
    with pytest.raises(ValueError, match="requires approved openpyxl"):
        excel.export(RUN, tmp_path / "no-writer")
    assert not (tmp_path / "no-writer").exists()


def test_fixture_example_manifest(tmp_path: Path) -> None:
    example = tmp_path / "example"
    excel.export(RUN, example, COMPARISON)
    manifest = json.loads((example / excel.MANIFEST).read_text(encoding="utf-8"))
    assert manifest["outputs"][excel.NAME] == digest(example / excel.NAME)
    assert manifest["source_manifest_sha256"] == digest(RUN / "run_manifest.json")
    assert manifest["comparison_manifest_sha256"] == digest(COMPARISON / "comparison_manifest.json")
    assert manifest["native_excel_review"] == "NOT_PERFORMED"
    assert manifest["report_version"] == excel.REPORT_VERSION


def require_writer() -> Any:
    return pytest.importorskip("openpyxl", reason="optional report writer; see tool README")


def test_workbook_roundtrip_and_repeat(tmp_path: Path) -> None:
    require_writer()
    before = {p: digest(p) for d in (RUN, COMPARISON) for p in d.iterdir()}
    report = prepare(RUN, COMPARISON)
    for name in ("first", "second"):
        path = excel.export(RUN, tmp_path / name, COMPARISON)
        excel.verify_workbook(design_report(report), path)
        manifest = json.loads((path.parent / excel.MANIFEST).read_text(encoding="utf-8"))
        assert manifest["outputs"][excel.NAME] == digest(path)
        assert manifest["sheet_data_rows"]["Flows"] == 72
        book = require_writer().load_workbook(path)
        try:
            assert book.active.title == "Regional Flow Summary"
            ws = book["Flavell Summary"]
            assert [ws.cell(excel.HEADER_ROW, n).value for n in range(1, 10)] == [
                "Catchment",
                "Method",
                "1 in 2 years",
                "1 in 5 years",
                "1 in 10 years",
                "1 in 20 years",
                "1 in 50 years",
                "1 in 100 years",
                "Review",
            ]
            assert ws.cell(excel.HEADER_ROW + 1, 2).value == "Flavell (2000)"
            assert not ws.column_dimensions["I"].hidden
            assert ws.column_dimensions["I"].collapsed
            assert ws.column_dimensions["J"].hidden
            assert ws.column_dimensions["J"].outlineLevel == 1
            assert all(tab.sheet_state == "visible" for tab in book.worksheets)
            # The raw method code remains accessible after expanding the audit group.
            assert ws.cell(excel.HEADER_ROW + 1, 10).value == "FLAVELL_PILBARA_2000"
        finally:
            book.close()

    assert before == {p: digest(p) for d in (RUN, COMPARISON) for p in d.iterdir()}
    excel.verify_workbook(design_report(report), tmp_path / "first" / excel.NAME)


def test_cell_formula_injection_and_zero(tmp_path: Path) -> None:
    xlsx = require_writer()
    report = prepare(RUN)
    payloads = (
        "=1+1",
        "+SUM(1,2)",
        "-cmd|' /C calc'!A0",
        "@SUM(1,2)",
        "#REF!",
        ' =HYPERLINK("http://example.invalid")',
    )
    special = Sheet(
        "Literal test",
        "Synthetic adversarial text, never executable",
        ("text", "number", "missing"),
        tuple((p, 0.0, None) for p in payloads),
    )
    report = replace(report, sheets=(special,))
    path = tmp_path / "literal.xlsx"
    excel.write_workbook(report, path)
    book = xlsx.load_workbook(path)
    try:
        for i, text in enumerate(payloads, excel.HEADER_ROW + 1):
            cell = book.active.cell(i, 1)
            assert cell.value == text
            assert cell.data_type == "s"
            assert book.active.cell(i, 2).value == 0
            assert book.active.cell(i, 3).value is None
    finally:
        book.close()


@pytest.mark.parametrize("value", ["x" * 32768, "bad\x00control"])
def test_no_silent_cell_truncation(tmp_path: Path, value: str) -> None:
    require_writer()
    report = prepare(RUN)
    special = Sheet("Long test", "Reject invalid strings", ("text",), ((value,),))
    with pytest.raises(ValueError, match=r"cell limit|illegal XML"):
        excel.write_workbook(replace(report, sheets=(special,)), tmp_path / "invalid.xlsx")


def test_cli_failure_no_output(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cli: Any = import_module("ryan_library.functions.hydrology.regional_flow_reporting.__main__")
    destination = tmp_path / "new-report"
    monkeypatch.setattr("sys.argv", ["report", "--source", str(tmp_path / "absent"), "--output", str(destination)])
    assert cli.main() == 1
    assert not destination.exists()


@pytest.mark.parametrize(
    ("filename", "field", "value", "match"),
    [
        ("catchments.csv", "area_km2", "2000", "trace/catchment"),
        ("flow_comparison.csv", "warnings", "changed", "flow/trace warning"),
        ("flow_comparison.csv", "aep_percent", "39.5", "inconsistent Flavell"),
        ("rffe_request_manifest.csv", "request_id", "f" * 64, "RFFE request identity"),
        ("rffe_review_template.csv", "aep_percent", "75", "template identity"),
    ],
)
def test_rehashed_inconsistent_sources(tmp_path: Path, filename: str, field: str, value: str, match: str) -> None:
    run = clone(tmp_path)
    mutate_csv(run, filename, field, value)
    with pytest.raises(ValueError, match=match):
        prepare(run)


def test_rehashed_comparison_result_not_controller(tmp_path: Path) -> None:
    comp = shutil.copytree(COMPARISON, tmp_path / "comparison")
    mutate_csv(comp, "pilbara_rffp_comparison.csv", "combined_flow_m3s", "12", manifest_name="comparison_manifest.json")
    with pytest.raises(ValueError, match="declared controller"):
        prepare(RUN, comp)


def test_dictionary_uses_installed_ryan_tools(tmp_path: Path) -> None:
    if find_spec("ryan_library") is None and os.environ.get("REQUIRE_RYAN_TOOLS") != "1":
        pytest.skip("Optional hydrology extra is not installed")
    installed_version = version("ryan-tools")
    source = prepare(RUN, COMPARISON)
    displayed = tuple(excel.presentation(tab)[0] for tab in source.sheets)
    dictionary = excel.presentation_dictionary(source)
    expected = [(tab.name, excel.heading(key), key) for tab in displayed for key in tab.columns]
    assert [row[:3] for row in dictionary.rows] == expected
    assert all(row[3] and row[4] for row in dictionary.rows)
    assert len(set(expected)) == len(expected)
    assert any("source ARI" in str(row[3]) for row in dictionary.rows if row[2] == "Q_2_source_ARI_yr_m3s")
    assert any("annual AEP" in str(row[3]) for row in dictionary.rows if row[2] == "Q_50_annual_AEP_pct_m3s")
    path = excel.export(RUN, tmp_path / "dictionary", COMPARISON, data_dictionary=True)
    designed = design_report(source)
    current_dictionary = excel.presentation_dictionary(designed)
    excel.verify_workbook(replace(designed, sheets=(*designed.sheets, current_dictionary)), path)
    manifest = json.loads((path.parent / excel.MANIFEST).read_text(encoding="utf-8"))
    current_expected = [
        (tab.name, excel.heading(key), key) for tab in designed.sheets for key in excel.presentation(tab)[0].columns
    ]
    assert [row[:3] for row in current_dictionary.rows] == current_expected
    assert all(row[3] and row[4] for row in current_dictionary.rows)
    assert manifest["sheet_data_rows"]["data-dictionary"] == len(current_expected)
    assert manifest["data_dictionary_builder"] == f"ryan-tools {installed_version}"
    assert manifest["outputs"][excel.NAME] == digest(path)


def test_dictionary_requires_explicit_metadata() -> None:
    from ryan_library.functions.hydrology.regional_flow_reporting.dictionary import definition

    with pytest.raises(ValueError, match="Missing regional report dictionary definition"):
        definition("unknown_future_column")


def test_generated_design_copies_every_result_and_preserves_original_audit() -> None:
    source = prepare(RUN, COMPARISON)
    report = design_report(source)
    assert report.sheets[0].name == "Regional Flow Summary"
    assert [tab.name for tab in report.sheets][:8] == [
        "Regional Flow Summary",
        "Review",
        "Optional RFFP Max",
        "Catchments",
        "Flavell 2000",
        "Flavell 2006",
        "Method notes",
        "References",
    ]
    for tab in source.sheets:
        if tab.name != "Review":
            assert sheet(report, tab.name).columns == tab.columns
            assert sheet(report, tab.name).rows == tab.rows
    flows = records(source, "Flows")
    comparison = records(source, "Optional RFFP Max")
    main = records(report, "Regional Flow Summary")
    assert len(main) == 24
    for row in main:
        cid = row["catchment_id"]
        ari = int(row["event"].split()[2])
        for method, key in (
            ("FLAVELL_PILBARA_2000", "flow_2000_m3s"),
            ("FLAVELL_PILBARA_2006", "flow_2006_m3s"),
            ("ARR_RFFE", "rffe_flow_m3s"),
        ):
            original = next(
                r
                for r in flows
                if r["catchment_id"] == cid
                and r["method"] == method
                and (r["aep_percent"] == 100 / ari if method == "ARR_RFFE" else r["source_ari_years"] == ari)
            )
            assert row[key] == original["flow_m3s"]
        diagnostic = next(r for r in comparison if r["catchment_id"] == cid and r["source_ari_years"] == ari)
        assert row["combined_flow_m3s"] == diagnostic["combined_flow_m3s"]
    traces = records(source, "Calculation Trace")
    for name, method in (("Flavell 2000", "FLAVELL_PILBARA_2000"), ("Flavell 2006", "FLAVELL_PILBARA_2006")):
        details = records(report, name)
        assert any(r["equation"] and "Q(T)" in r["equation"] for r in details)
        assert {r["catchment_id"] for r in details if r["catchment_id"] is not None} == {
            r["catchment_id"] for r in flows if r["method"] == method and r["flow_m3s"] is not None
        }
        for row in details:
            if row["source_trace_record"] is None:
                continue
            trace = next(
                r
                for r in traces
                if r["source_trace_record"] == row["source_trace_record"] and r["json_pointer"] == row["json_pointer"]
            )
            assert row["recorded_value"] == trace["value"]
    without = design_report(prepare(RUN))
    assert "Optional RFFP Max" not in {tab.name for tab in without.sheets}
    assert "combined_flow_m3s" not in sheet(without, "Regional Flow Summary").columns


def test_generated_design_blank_cells_and_tabs(tmp_path: Path) -> None:
    xlsx = require_writer()
    path = excel.export(RUN, tmp_path / "design", COMPARISON)
    book = xlsx.load_workbook(path)
    try:
        main = book["Regional Flow Summary"]
        assert main.sheet_properties.tabColor.rgb.endswith("24777D")
        assert book["References"].sheet_properties.tabColor.rgb.endswith("756A95")
        assert book["Flows"].sheet_properties.tabColor.rgb.endswith("A4A4A4")
        assert not any(tab.title == "Inputs" for tab in book)
        assert all(tab.sheet_state == "visible" for tab in book)
        missing = [
            cell for row in main.iter_rows(min_row=5, min_col=3, max_col=6) for cell in row if cell.value is None
        ]
        assert missing
        assert all(cell.fill.fgColor.rgb.endswith("FFF0CF") for cell in missing)
    finally:
        book.close()


def test_no_calculation_sheet_when_no_method_result() -> None:
    source = prepare(RUN)
    flows = sheet(source, "Flows")
    index = flows.columns.index("flow_m3s")
    unavailable = replace(
        flows, rows=tuple(tuple(None if i == index else v for i, v in enumerate(row)) for row in flows.rows)
    )
    report = design_report(
        replace(source, sheets=tuple(unavailable if s.name == "Flows" else s for s in source.sheets))
    )
    assert not {"Flavell 2000", "Flavell 2006"} & {s.name for s in report.sheets}
    assert all(
        row["flow_2000_m3s"] is None and row["flow_2006_m3s"] is None
        for row in records(report, "Regional Flow Summary")
    )
