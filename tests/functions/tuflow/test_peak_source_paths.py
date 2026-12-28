"""Check source identity through representative selection and culvert reporting."""

from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest
from openpyxl import load_workbook

from ryan_library.functions import ensemble_settings as params
from ryan_library.functions.tuflow.culvert_peaks import compare_culvert_peaks
from ryan_library.orchestrators.tuflow import tuflow_culverts_mean as culvert_reports
from ryan_library.processors.tuflow.base_processor import BaseProcessor
from ryan_library.processors.tuflow.maximums_1d.CmxProcessor import CmxProcessor
from ryan_library.processors.tuflow.maximums_1d.NmxProcessor import NmxProcessor
from ryan_library.processors.tuflow.other_processors.EOFProcessor import EOFProcessor
from ryan_library.processors.tuflow.processor_collection import ProcessorCollection

RUN = "Selection_01.00p_00120m_TP01"
LOWER = params.Policy(params.STAT.MEAN, params.REP.NEAREST_LOWER, params.RANK.REPRESENTATIVE)
WITHOUT_EVENT = params.Policy(params.STAT.MEAN, params.REP.NONE, params.RANK.STATISTIC)


@pytest.mark.parametrize("field", ["path", "rel_path", "directory_path", "discharge_path"])
def test_culvert_tied_values_use_one_source_after_reversing_rows(field: str) -> None:
    frame = pd.DataFrame(
        {
            "Chan ID": ["C01"] * 3,
            "duration_text": ["00120m"] * 3,
            "tp_text": ["TP01", "TP01", "TP03"],
            "tp_numeric": [1, 1, 3],
            "internalName": ["repeated", "repeated", "third"],
            "file": ["same.csv", "same.csv", "third.csv"],
            field: ["z/source", "a/source", "third/source"],
            "Q": [0.6, 0.6, 0.9],
            "V": [7.0, 8.0, 9.0],
        }
    )
    original = frame.copy(deep=True)
    policies = {"nearest": LOWER, "statistic": WITHOUT_EVENT}
    results = compare_culvert_peaks(frame, policies)
    reversed_results = compare_culvert_peaks(frame.iloc[::-1], policies)
    for name, result in results.items():
        pd.testing.assert_frame_equal(result.critical, reversed_results[name].critical, check_exact=True)
    pd.testing.assert_frame_equal(frame, original, check_exact=True)
    nearest = results["nearest"].critical.iloc[0]
    assert (nearest["adopted_Q"], nearest["adopted_V"], nearest["adopted_tp_text"]) == (0.6, 8.0, "TP01")
    assert nearest["adopted_file"] == "same.csv"
    assert nearest[f"adopted_{field}"] == "a/source"
    assert pd.isna(results["statistic"].critical.iloc[0][f"adopted_{field}"])

    no_paths = compare_culvert_peaks(frame.drop(columns=["file", field]), {"nearest": LOWER})["nearest"].critical
    assert "adopted_file" not in no_paths
    assert f"adopted_{field}" not in no_paths


def _process(path: Path, content: str, processor_type: type[BaseProcessor]) -> BaseProcessor:
    path.parent.mkdir(exist_ok=True)
    path.write_text(content, encoding="utf-8")
    processor = processor_type(file_path=path, include_path_columns=False)
    processor.process()
    assert processor.processed
    return processor


def test_culvert_workbook_names_the_q_file_without_changing_independent_maxima(tmp_path: Path) -> None:
    name = f"{RUN}_1d_Cmx.csv"
    sources = [
        _process(
            tmp_path / folder / name,
            f"Chan ID,Time Qmax,Qmax,Vmax,Time Vmax\nC01,0.5,{discharge},{velocity},0.75\n",
            CmxProcessor,
        )
        for folder, discharge, velocity in (("a-lower", 5, 13), ("b-maximum", 10, 7), ("z-maximum", 10, 4))
    ]
    nmx = _process(
        tmp_path / f"{RUN}_1d_Nmx.csv",
        "Node ID,Hmax,Time Hmax\nC01.1,16,0.5\nC01.2,15,0.5\n",
        NmxProcessor,
    )
    eof = _process(
        tmp_path / f"{RUN}.eof",
        "CULVERT AND PIPE DATA\n"
        "Channel  Type  Num_barrels  US_Invert  DS_Invert  US_Obvert  DS_Obvert  Length  Slope  "
        "Mannings_n  Diam_Width  Height  Inlet_Height  Inlet_Width  Entry Loss  Exit Loss  Fixed Loss  Ent/Exit Losses\n"
        "C01  C  1  10  9  12  11  100  0.01  0.013  2  2  2  2  0.5  1  0  1.5\n\n",
        EOFProcessor,
    )
    collection = ProcessorCollection()
    for processor in (*sources, nmx, eof):
        collection.add_processor(processor)
    default = collection.combine_1d_maximums()
    with_source = collection.combine_1d_maximums(keep_discharge_source=True)
    assert len(with_source) == 1
    pd.testing.assert_frame_equal(with_source.drop(columns=["discharge_file", "discharge_path"]), default)
    collection.processors.reverse()
    pd.testing.assert_frame_equal(collection.combine_1d_maximums(keep_discharge_source=True), with_source)
    selected_path = str(tmp_path / "b-maximum" / name)
    aggregate = with_source.iloc[0]
    assert (aggregate["Q"], aggregate["V"], aggregate["Height"]) == (10.0, 13.0, 2.0)
    assert (aggregate["discharge_file"], aggregate["discharge_path"]) == (name, selected_path)

    with patch.object(culvert_reports, "bulk_read_and_merge_tuflow_csv", return_value=collection):
        assert culvert_reports.run_culvert_mean_report(script_directory=tmp_path, use_live_dashboard=False)
    (report,) = tmp_path.glob("*_culvert_mean_peaks.xlsx")
    workbook = load_workbook(report, read_only=True, data_only=True)
    try:
        headers, values = workbook["aep-mean-max"].iter_rows(values_only=True)
        peak = dict(zip(headers, values, strict=True))
    finally:
        workbook.close()
    assert (peak["adopted_Q"], peak["adopted_V"], peak["adopted_US_h"], peak["adopted_DS_h"]) == (10, 13, 16, 15)
    assert (peak["adopted_discharge_file"], peak["adopted_discharge_path"]) == (name, selected_path)
