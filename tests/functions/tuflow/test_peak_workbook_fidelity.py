"""Imported identifiers and coverage assumptions must survive every report mode."""

from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest
from openpyxl import load_workbook

from ryan_library.functions import ensemble_settings as params
from ryan_library.functions.excel_export import ExcelExporter
from ryan_library.functions.tuflow import pomm_utils
from ryan_library.functions.tuflow.peak_comparison import write_peak_comparison
from ryan_library.orchestrators.tuflow import peak_check_po_csvs, tuflow_timeseries_stability

IDENTIFIERS = ["=1+1", "#N/A", "001"]
POLICY = params.Policy(params.STAT.MEAN, params.REP.NEAREST_LOWER, params.RANK.REPRESENTATIVE)


def _observations() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "aep_text": "01p",
                "Location": location,
                "Type": "Flow",
                "trim_runcode": "Base",
                "duration_text": f"{minutes:05d}m",
                "tp_text": f"TP{tp:02}",
                "AbsMax": peak,
            }
            for minutes, peak in ((30, 0), (60, 2), (120, 1))
            for location in IDENTIFIERS
            for tp in (1, 2)
        ]
    )


@pytest.mark.parametrize("mode", ["preset", "single", "comparison"])
def test_pomm_coverage_dictionary(tmp_path: Path, mode: str) -> None:
    pomm_utils.save_peak_report_mean(
        _observations(),
        tmp_path,
        "case",
        standard_durations=(30, 60, 120),
        expected_tps=("02", "TP01"),
        selection=POLICY if mode == "single" else None,
        selections={"=mean": POLICY} if mode == "comparison" else None,
    )
    (path,) = tmp_path.glob("*.xlsx")
    book = load_workbook(path, read_only=True)
    try:
        metadata = {
            key: value
            for kind, key, value, *_ in book["data-dictionary"].iter_rows(values_only=True)
            if kind == "metadata"
        }
        assert metadata["Expected storms per duration"] == "2"
        assert metadata["Expected temporal patterns"] == "TP01, TP02"
        assert metadata["Standard duration schedule (minutes)"] == "30, 60, 120"
    finally:
        book.close()


def test_report_keeps_count_and_schedule_when_all_observations_are_invalid() -> None:
    data = _observations().assign(AbsMax=float("nan"))
    report = pomm_utils.select_pomm_peaks(data, POLICY, standard_durations=(30, 60, 120), expected_tp_count=2)
    assert report.critical.empty
    metadata = report.critical.attrs["coverage_settings"]
    assert metadata["Expected storms per duration"] == "2"
    assert metadata["Standard duration schedule (minutes)"] == "30, 60, 120"
    assert "Expected temporal patterns" not in metadata


def test_comparison_rejects_different_coverage_settings(tmp_path: Path) -> None:
    results = pomm_utils.compare_pomm_peaks(_observations(), {"one": POLICY, "two": POLICY})
    results["two"].critical.attrs["coverage_settings"] = {"Expected storms per duration": "11"}
    with pytest.raises(ValueError, match="coverage settings"):
        write_peak_comparison(tmp_path / "mixed.xlsx", results, population="Flow")
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("workflow", ["peak", "stability"])
def test_po_locations_round_trip_as_text_in_both_formats(tmp_path: Path, workflow: str) -> None:
    source = tmp_path / "Case_PO.csv"
    source.write_text(
        "Index,Time,Flow,Flow,Flow\n,(h),=1+1,#N/A,001\n0,0,0,0,0\n1,1,1,2,3\n2,2,0,0,0\n3,3,0,0,0\n4,4,0,0,0\n",
        encoding="utf-8",
    )
    module = peak_check_po_csvs if workflow == "peak" else tuflow_timeseries_stability
    assert module.main_processing(
        paths_to_process=[tmp_path],
        output_dir=tmp_path,
        export_mode="both",
        datatype_include=("Flow",),
        max_workers=1,
        use_live_dashboard=False,
    )
    book = load_workbook(next(tmp_path.glob("*.xlsx")), read_only=True)
    try:
        rows = book["Summary"].iter_rows()
        column = [cell.value for cell in next(rows)].index("location")
        assert {(row[column].value, row[column].data_type) for row in rows} == {(v, "s") for v in IDENTIFIERS}
    finally:
        book.close()
    assert set(pd.read_parquet(next(tmp_path.glob("*.parquet.gzip")))["location"]) == set(IDENTIFIERS)


def test_literal_text_preserves_header_types_and_allows_fallback(tmp_path: Path) -> None:
    frame = pd.DataFrame(
        {"=header": ["#N/A"], "zero": [0], "ready": [False], "empty": [None], "flow": [3.14159265358979]}
    )
    exporter = ExcelExporter()
    exporter.save_to_excel(
        frame,
        output_directory=tmp_path,
        file_name="check",
        literal_text=True,
        include_data_dictionary=True,
        data_dictionary_metadata={"Source": "=source"},
    )
    book = load_workbook(tmp_path / "check.xlsx", read_only=True)
    try:
        header, values = book["Export"].iter_rows()
        assert (header[0].value, header[0].data_type) == ("=header", "s")
        assert [cell.value for cell in values] == ["#N/A", 0, False, None, 3.14159265358979]
        assert [cell.data_type for cell in values[:3]] == ["s", "n", "b"]
        assert ("=source", "s") in {(cell.value, cell.data_type) for row in book["data-dictionary"] for cell in row}
    finally:
        book.close()
    with patch.object(ExcelExporter, "_exceeds_excel_limits", return_value=True):
        exporter.save_to_excel(frame, output_directory=tmp_path, file_name="large", literal_text=True)
    exporter.save_to_excel(frame, output_directory=tmp_path, file_name="only", literal_text=True, export_mode="parquet")
    assert sorted(p.suffix for p in tmp_path.iterdir()) == [".csv", ".gzip", ".gzip", ".xlsx"]
    for parquet in tmp_path.glob("*.parquet.gzip"):
        pd.testing.assert_frame_equal(pd.read_parquet(parquet), frame)
