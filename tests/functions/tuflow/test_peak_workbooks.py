"""Verify workbook cells across preset, custom and named peak exports."""

from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock, patch

import pandas as pd
import pytest
from openpyxl import Workbook, load_workbook

from ryan_library.functions import ensemble_settings as params
from ryan_library.functions.excel_export import ExcelExporter
from ryan_library.functions.tuflow.peak_comparison import peak_workbook_options
from ryan_library.functions.tuflow.pomm_report import save_peak_report_mean
from ryan_library.orchestrators.tuflow import tuflow_culverts_mean as culverts

IDENTIFIERS = ("=1+1", "#REF!", "001")
UPPER = params.Policy(params.STAT.MEDIAN_UPPER, params.REP.UPPER_MIDDLE, params.RANK.STATISTIC)
NO_EVENT = params.Policy(params.STAT.MEAN, params.REP.NONE, params.RANK.STATISTIC)


@pytest.fixture
def observations() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "Location": location,
                "Type": "Flow",
                "Chan ID": location,
                "duration_text": "0060m",
                "aep_text": "1p",
                "trim_runcode": "test",
                "tp_text": tp,
                "internalName": run,
                "file": f"{run}_POMM.csv",
                "AbsMax": value,
                "SignedAbsMax": value,
                "Q": value,
            }
            for location in IDENTIFIERS
            for tp, run, value in (("TP01", "002", 0), ("TP02", "#N/A", 4.5))
        ]
    )


def _rows(path: Path, name: str) -> list[dict[str, tuple[object, str]]]:
    workbook = load_workbook(path, read_only=True, data_only=False)
    try:
        rows = workbook[name].iter_rows()
        columns = [str(cell.value) for cell in next(rows)]
        return [dict(zip(columns, [(cell.value, cell.data_type) for cell in row], strict=True)) for row in rows]
    finally:
        workbook.close()


@pytest.mark.parametrize("mode", ["preset", "single", "named"])
def test_pomm_peak_exports_store_literal_identifiers_and_keep_values(
    tmp_path: Path, observations: pd.DataFrame, mode: str
) -> None:
    def save() -> None:
        if mode == "named":
            save_peak_report_mean(observations, tmp_path, "test", selections={"#N/A": UPPER, "001": NO_EVENT})
        else:
            save_peak_report_mean(observations, tmp_path, "test", selection=UPPER if mode == "single" else None)

    save()
    (path,) = tmp_path.glob("*.xlsx")
    if mode == "preset":
        raw_name, summary_name = "POMM", "aep-mean-max"
        metric, value, run = "mean_PeakFlow", 0, "002"
    elif mode == "single":
        raw_name, summary_name = "POMM", "aep-selection-max"
        metric, value, run = "statistic_value", 4.5, "#N/A"
    else:
        raw_name, summary_name = "raw-peaks", "critical-duration"
        metric, value, run = "statistic_value", 4.5, "#N/A"
        assert [row["selection_name"] for row in _rows(path, "selections")] == [("#N/A", "s"), ("001", "s")]

    assert {row["Location"] for row in _rows(path, raw_name)} == {(name, "s") for name in IDENTIFIERS}
    summary = _rows(path, summary_name)
    if mode == "named":
        no_event = [row for row in summary if row["selection_name"] == ("001", "s")]
        assert len(no_event) == len(IDENTIFIERS)
        assert all(row["internalName"][0] is None and row[metric] == (2.25, "n") for row in no_event)
        summary = [row for row in summary if row["selection_name"] == ("#N/A", "s")]
    assert {row["Location"] for row in summary} == {(name, "s") for name in IDENTIFIERS}
    assert {row["internalName"] for row in summary} == {(run, "s")}
    assert {row["count_TP"] for row in summary} == {(2, "n")}
    assert {row[metric] for row in summary} == {(value, "n")}

    original = path.read_bytes()
    with pytest.raises(FileExistsError, match="Report already exists"):
        save()
    assert path.read_bytes() == original


def test_culvert_single_export_keeps_literal_channels_and_adopted_event(
    tmp_path: Path, observations: pd.DataFrame
) -> None:
    collection = Mock(processors=[object()])
    collection.combine_1d_maximums.return_value = observations
    with patch.object(culverts, "bulk_read_and_merge_tuflow_csv", return_value=collection):
        assert culverts.run_culvert_mean_report(script_directory=tmp_path, use_live_dashboard=False, selection=UPPER)
    (path,) = tmp_path.glob("*.xlsx")
    summary = _rows(path, "aep-selection-max")
    assert {row["Chan ID"] for row in summary} == {(name, "s") for name in IDENTIFIERS}
    assert {row["adopted_internalName"] for row in summary} == {("#N/A", "s")}
    assert {row["statistic_Q"] for row in summary} == {(4.5, "n")}
    assert {row["count"] for row in summary} == {(2, "n")}


def test_peak_oversize_fallback_is_preserved_for_single_reports(
    tmp_path: Path, observations: pd.DataFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ExcelExporter, "MAX_EXCEL_ROWS", 2)
    save_peak_report_mean(observations, tmp_path, "test", selection=UPPER)
    assert not list(tmp_path.glob("*.xlsx"))
    parquet = tmp_path / "test_selection_peaks_POMM.parquet.gzip"
    csv = tmp_path / "test_selection_peaks_POMM.csv"
    assert set(pd.read_parquet(parquet)["Location"]) == set(IDENTIFIERS)
    assert set(pd.read_csv(csv, dtype=str)["Location"]) == set(IDENTIFIERS)

    existing = set(tmp_path.iterdir())
    with pytest.raises(ValueError, match="require an Excel workbook"):
        save_peak_report_mean(observations, tmp_path, "too-big", selections={"review": UPPER})
    assert set(tmp_path.iterdir()) == existing


def test_staged_peak_mismatch_refuses_publication(tmp_path: Path) -> None:
    frame = pd.DataFrame({"Location": ["=1+1"], "count_TP": [2]})

    def damage(book: Workbook) -> None:
        book["Summary"]["B2"] = "2"

    with pytest.raises(ValueError, match=r"Summary.*row 2, column 2"):
        ExcelExporter().save_to_excel(
            frame,
            sheet_name="Summary",
            output_directory=tmp_path,
            workbook_options=replace(peak_workbook_options({"Summary": frame}), customise=damage),
        )
    assert not list(tmp_path.iterdir())
