"""Small raw-file oracles for POMM peaks and archived 1D flow regimes."""

from csv import writer
from pathlib import Path
from shutil import copy2

import pandas as pd
import pytest

from ryan_library.functions.excel_export import DATA_DICTIONARY_SHEET_NAME
from ryan_library.functions.tuflow import tuflow_common
from ryan_library.orchestrators.tuflow.pomm_combine import main_processing as export_combined_pomm
from ryan_library.orchestrators.tuflow.pomm_max_items import export_mean_peak_report, export_median_peak_report
from ryan_library.orchestrators.tuflow.tuflow_culverts_timeseries import main_processing as export_culvert_timeseries


@pytest.fixture(autouse=True)
def use_serial_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep real file processing and outcomes while isolating worker transport."""

    def one_worker(*, num_files: int) -> int:
        return min(num_files, 1)

    monkeypatch.setattr(tuflow_common, "calculate_pool_size", one_worker)


@pytest.fixture
def ensemble_sources(tmp_path: Path) -> Path:
    source = tmp_path / "sources"
    source.mkdir()
    events = (
        ("0060m", "TP01", 0, 0, 0),
        ("0060m", "TP02", 2, -6, 2),
        ("0060m", "TP03", 10, 0, -99999),
        ("0060m", "TP04", 12, 0, -3),
        ("0120m", "TP01", 7, 0, 1),
        ("0120m", "TP02", 9, 0, -99999),
    )
    for duration, tp, flow_max, flow_min, level in events:
        run = f"Ensemble_01p_{duration}_{tp}"
        with (source / f"{run}_POMM.csv").open("w", encoding="utf-8", newline="") as stream:
            writer(stream).writerows(
                (
                    (run, "Location", "Flow", "Water Level", "Flow"),
                    ("", "Time", "Outlet", "Outlet", "Unselected"),
                    ("", "Maximum (Extracted from Time Series)", flow_max, level, 1000),
                    ("", "Time of Maximum", 0.25, 0.5, 0.25),
                    ("", "Minimum (Extracted From Time Series)", flow_min, level, 0),
                    ("", "Time of Minimum", 0.75, 0.0, 0),
                )
            )
    for tp, line, q in (("TP01", "Outlet", -11), ("TP02", "Outlet", 13), ("TP03", "Unselected", 1000)):
        (source / f"Ensemble_01p_0060m_{tp}_RLL_Qmx.csv").write_text(
            f"ID,Qmax,Time Qmax,dQmax,Time dQmax,H\n{line},{q},0.5,0.1,0.75,2\n", encoding="utf-8"
        )
    return source


@pytest.mark.parametrize(
    (
        "kind",
        "suffix",
        "duration_sheet",
        "peak_sheet",
        "value_column",
        "expected_flow",
        "flow_event",
        "expected_line",
        "line_event",
    ),
    [
        ("mean", "mean", "aep-dur-mean", "aep-mean-max", "mean_PeakFlow", 7, "0120m_TP01", 11, "0060m_TP01"),
        ("median", "med", "aep-dur-max", "aep-max", "MedianAbsMax", 10, "0060m_TP03", 13, "0060m_TP02"),
    ],
)
def test_peak_workbooks_retain_population_and_event_provenance(
    ensemble_sources: Path,
    tmp_path: Path,
    kind: str,
    suffix: str,
    duration_sheet: str,
    peak_sheet: str,
    value_column: str,
    expected_flow: int,
    flow_event: str,
    expected_line: int,
    line_event: str,
) -> None:
    export = export_mean_peak_report if kind == "mean" else export_median_peak_report
    assert export(
        script_directory=tmp_path,
        paths_to_process=[ensemble_sources],
        locations_to_include=["Outlet"],
        log_level="WARNING",
        use_live_dashboard=False,
    )
    (path,) = tmp_path.glob(f"*_{suffix}_peaks.xlsx")
    workbook = pd.read_excel(path, sheet_name=None)  # pyright: ignore[reportUnknownMemberType]
    peak = workbook[peak_sheet].set_index("Type")
    duration = workbook[duration_sheet].set_index(["Type", "duration_text"])
    raw = workbook["POMM"]
    dictionary = workbook[DATA_DICTIONARY_SHEET_NAME]

    # Flow magnitudes 0, 6, 10, 12 in 60 min give representative mean 6 and upper median 10.
    # The 120 min values 7, 9 give representative mean 7 and upper median 9.
    assert peak.index.is_unique
    assert duration.index.is_unique
    assert set(peak.index) == {"Flow", "Water Level", "Q"}
    assert set(peak["Location"]) == {"Outlet"}
    assert peak[value_column].to_dict() == {"Flow": expected_flow, "Water Level": 2, "Q": expected_line}
    for measurement, event, source in (("Flow", flow_event, "POMM"), ("Q", line_event, "RLL_Qmx")):
        run = f"Ensemble_01p_{event}"
        assert peak.loc[measurement, "internalName"] == run
        assert peak.loc[measurement, "file"] == f"{run}_{source}.csv"

    assert peak["count_TP_aep"].to_dict() == {"Flow": 6, "Water Level": 4, "Q": 2}
    assert peak["count_duration"].to_dict() == {"Flow": 2, "Water Level": 2, "Q": 1}
    assert duration["count_TP"].to_dict() == {
        ("Flow", "0060m"): 4,
        ("Flow", "0120m"): 2,
        ("Water Level", "0060m"): 3,
        ("Water Level", "0120m"): 1,
        ("Q", "0060m"): 2,
    }
    levels = duration.index.get_level_values("Type") == "Water Level"
    assert duration.loc[levels, "tp_population_status"].tolist() == ["PARTIAL", "PARTIAL"]
    assert len(raw) == 14
    assert set(raw["Location"]) == {"Outlet"}
    assert raw.loc[raw["Type"].eq("Q"), "SignedAbsMax"].sort_values().tolist() == [-11, 13]
    descriptions = dictionary.loc[dictionary["sheet"].eq("POMM")].set_index("column")["description"]
    assert "hours" in descriptions.loc["Tmax"]


def test_mixed_pomm_parquet_preserves_signed_source_columns(
    ensemble_sources: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    assert export_combined_pomm(
        paths_to_process=[ensemble_sources],
        locations_to_include=["Outlet"],
        export_mode="parquet",
        use_live_dashboard=False,
    )
    (path,) = tmp_path.glob("*_combined_POMM_combined_POMM.parquet.gzip")
    raw = pd.read_parquet(path)
    assert len(raw) == 14
    pomm = raw.loc[raw["file"].str.endswith("_POMM.csv")].set_index(["internalName", "Type"])
    assert pomm.index.is_unique
    assert set(pomm["Location"]) == {"Outlet"}
    reverse = pomm.loc[[("Ensemble_01p_0060m_TP02", "Flow")]].iloc[0]
    assert reverse[["Max", "Min", "AbsMax", "SignedAbsMax", "Tmax", "Tmin"]].tolist() == [2, -6, 6, -6, 0.25, 0.75]
    dry = pomm.loc[[("Ensemble_01p_0060m_TP03", "Water Level")]].iloc[0]
    assert dry[["Max", "Min"]].tolist() == [-99999, -99999]
    assert dry[["AbsMax", "SignedAbsMax"]].isna().all()
    line = raw.loc[raw["file"].str.endswith("_RLL_Qmx.csv")].sort_values("Q")
    assert line[["Chan ID", "Q", "Time"]].to_numpy().tolist() == [["Outlet", -11, 0.5], ["Outlet", 13, 0.5]]


def test_archived_culvert_flow_regime_and_discharge_roundtrip(tmp_path: Path) -> None:
    archive = Path(__file__).parents[2] / "test_data/tuflow/TUFLOW_Example_Model_Dataset/EG02/plot/csv"
    source = tmp_path / "sources"
    source.mkdir()
    for suffix in ("CF", "Q"):
        name = f"EG02_013_1d_{suffix}.csv"
        copy2(archive / name, source / name)

    assert export_culvert_timeseries(
        paths_to_process=[source],
        include_data_types=["CF", "Q"],
        locations_to_include=["FC01.1_R"],
        output_dir=tmp_path,
        export_mode="both",
        use_live_dashboard=False,
    )
    (excel_path,) = tmp_path.glob("*_1d_timeseries_data.xlsx")
    (parquet_path,) = tmp_path.glob("*_1d_timeseries_data_1d_timeseries_data.parquet.gzip")
    workbook = pd.read_excel(excel_path, sheet_name=None)  # pyright: ignore[reportUnknownMemberType]
    excel = workbook["1d_timeseries_data"]
    dictionary = workbook[DATA_DICTIONARY_SHEET_NAME]
    for result in (excel, pd.read_parquet(parquet_path)):
        series = result.set_index("Time")
        assert series.index.is_unique
        assert len(series) == 181
        assert set(series["Chan ID"]) == {"FC01.1_R"}
        assert set(series["internalName"]) == {"EG02_013"}
        assert series["CF"].value_counts().to_dict() == {"A": 95, "L": 71, "G": 10, "B": 4}
        codes = series["CF"].reindex([0.0, 0.016667, 0.966667]).tolist()
        assert pd.isna(codes[0])
        assert codes[1:] == ["G", "L"]
        assert series["Q"].reindex([0.0, 0.966667]).tolist() == pytest.approx([0, 53.024])
    cf = dictionary.loc[dictionary["column"].eq("CF")].iloc[0]
    assert cf["value_type"] == "string"
    assert "flow regime" in cf["description"]
