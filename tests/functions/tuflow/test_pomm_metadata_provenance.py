"""Regression test for the PyPI distribution name in POMM report provenance."""

# Tests deliberately call the internal metadata builder to validate the report contract.
# pyright: reportPrivateUsage=false

from pathlib import Path

import pandas as pd
import pytest
from pandas import DataFrame

from ryan_library.functions import ensemble_settings as params
from ryan_library.functions.excel_export import DATA_DICTIONARY_SHEET_NAME, ExcelExporter
from ryan_library.functions.tuflow.pomm_report import _build_metadata_rows, save_peak_report_mean, save_to_excel


def test_pomm_metadata_names_current_distribution() -> None:
    frame = DataFrame()
    rows = _build_metadata_rows(
        timestamp="2026-10-18",
        include_pomm=False,
        aep_dur_max=frame,
        aep_max=frame,
        aggregated_df=frame,
        aep_dur_sheet_name="AEP / duration",
        aep_sheet_name="AEP",
    )
    assert "ryan-tools version" in rows
    assert "ryan_functions version" not in rows


def test_pomm_units_match_workbook_and_oversize_csv(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    raw = DataFrame(
        {
            "Type": ["Flow", "Water Level", "Special"],
            "AbsMax": [3.0, 2.0, 1.0],
            "Tmax": [1.0, 2.0, 3.0],
            "path": ["flow.csv", "level.csv", "special.csv"],
        }
    )
    summary = raw[["Type", "AbsMax", "path"]].copy()
    output = tmp_path / "peaks.xlsx"
    save_to_excel(summary, summary, raw, output)
    excel_dictionary = pd.read_excel(output, sheet_name=DATA_DICTIONARY_SHEET_NAME, keep_default_na=False)  # pyright: ignore[reportUnknownMemberType]
    excel_raw = pd.read_excel(output, sheet_name="POMM", dtype={"AbsMax": float, "Tmax": float})  # pyright: ignore[reportUnknownMemberType]
    pd.testing.assert_frame_equal(excel_raw, raw)

    monkeypatch.setattr(ExcelExporter, "MAX_EXCEL_ROWS", 3)
    save_to_excel(summary, summary, raw, tmp_path / "fallback.xlsx")
    csv_dictionary = pd.read_csv(tmp_path / "fallback_data-dictionary.csv", keep_default_na=False)
    csv_raw = pd.read_csv(tmp_path / "fallback_POMM.csv")
    pd.testing.assert_frame_equal(csv_raw, raw)
    pd.testing.assert_frame_equal(
        csv_dictionary.loc[csv_dictionary["column"] != "Generated at"].reset_index(drop=True),
        excel_dictionary.loc[excel_dictionary["column"] != "Generated at"].reset_index(drop=True),
    )
    indexed = csv_dictionary.set_index(["sheet", "column"])
    assert indexed.loc[("POMM", "Tmax"), "unit"] == "h"
    assert indexed.loc[("POMM", "AbsMax"), "unit"] == ""
    assert indexed.loc[("metadata", "Expected unit for Type Flow"), "description"] == "m³/s"
    assert indexed.loc[("metadata", "Expected unit for Type Water Level"), "description"] == "m"
    assert "Unknown" in str(indexed.loc[("metadata", "Unlisted Type units"), "description"])
    assert ("metadata", "Expected unit for Type Special") not in indexed.index


def test_named_pomm_report_retains_policy_and_units_without_raw_sheet(tmp_path: Path) -> None:
    events = DataFrame(
        {
            "aep_text": ["01p"],
            "duration_text": ["0060m"],
            "Location": ["Outlet"],
            "Type": ["Velocity"],
            "trim_runcode": ["Run"],
            "AbsMax": [1.25],
            "tp_text": ["TP01"],
            "file": ["Run_POMM.csv"],
        }
    )
    policy = params.Policy(params.STAT.MEAN, params.REP.NEAREST_UPPER, params.RANK.STATISTIC)
    save_peak_report_mean(
        events, tmp_path, "named", include_pomm=False, selections={"mean": policy}, expected_tps=["TP01"]
    )
    with pd.ExcelFile(tmp_path / "named_pomm_comparison_peaks.xlsx") as workbook:
        assert workbook.sheet_names == ["selections", "aep-duration", "critical-duration", DATA_DICTIONARY_SHEET_NAME]
        durations = pd.read_excel(workbook, sheet_name="aep-duration")  # pyright: ignore[reportUnknownMemberType]
        assert durations["representative_value"].tolist() == [1.25]
        assert durations["file"].tolist() == ["Run_POMM.csv"]
        selections = pd.read_excel(workbook, sheet_name="selections")  # pyright: ignore[reportUnknownMemberType]
        assert selections["representative"].tolist() == [policy.representative.value]
        dictionary = pd.read_excel(workbook, sheet_name=DATA_DICTIONARY_SHEET_NAME, keep_default_na=False)  # pyright: ignore[reportUnknownMemberType]
        indexed = dictionary.set_index(["sheet", "column"])
        assert indexed.loc[("aep-duration", "representative_value"), "unit"] == ""
        assert indexed.loc[("metadata", "Expected unit for Type Velocity"), "description"] == "m/s"
