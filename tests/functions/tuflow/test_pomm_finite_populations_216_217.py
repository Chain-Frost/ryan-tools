"""Independent POMM finite-population, count and event provenance regressions."""

from itertools import permutations
from pathlib import Path

import pandas as pd
import pytest
from pandas import DataFrame

from ryan_library.functions import ensemble_settings as params
from ryan_library.functions.tuflow.pomm_utils import (
    find_aep_dur_max,
    find_aep_dur_mean,
    find_aep_dur_median,
    find_aep_max,
    find_aep_mean_max,
    find_aep_median_max,
    save_peak_report_mean,
    save_peak_report_median,
)


def _events(values: list[float], duration: str = "0060m") -> DataFrame:
    return DataFrame(
        {
            "aep_text": ["01p"] * len(values),
            "duration_text": [duration] * len(values),
            "Location": ["Outlet"] * len(values),
            "Type": ["Flow"] * len(values),
            "trim_runcode": ["Scenario"] * len(values),
            "tp_text": [f"TP{index:02d}" for index in range(1, len(values) + 1)],
            "tp_numeric": list(range(1, len(values) + 1)),
            "AbsMax": values,
            "internalName": [f"Scenario_01p_{duration}_TP{index:02d}" for index in range(1, len(values) + 1)],
            "file": [f"Scenario_01p_{duration}_TP{index:02d}_POMM.csv" for index in range(1, len(values) + 1)],
        }
    )


def test_upper_middle_uses_sixth_of_ten_finite_members() -> None:
    group = _events([float(index) for index in range(1, 11)])
    row = find_aep_dur_median(group).iloc[0]
    assert row["MedianAbsMax"] == 6
    assert row["median_TP"] == "TP06"
    assert row["count_TP"] == 10
    assert row["count_unusable_TP"] == 0
    assert row["tp_population_status"] == "OK"


def test_nearest_mean_tie_provenance_is_from_one_event_in_every_permutation() -> None:
    # TP01=4, TP02=1, TP03=3, TP04=2; mean 2.5.
    # Lower adjacent value 2, TP04 wins the tie; median is value 3, TP03.
    source = _events([4, 1, 3, 2])
    for ordering in permutations(range(4)):
        group = source.iloc[list(ordering)].reset_index(drop=True)
        median_row = find_aep_dur_median(group).iloc[0]
        mean_row = find_aep_dur_mean(group).iloc[0]
        assert median_row["MedianAbsMax"] == 3
        assert median_row["median_TP"] == "TP03"
        assert median_row["internalName"] == "Scenario_01p_0060m_TP03"
        assert median_row["file"] == "Scenario_01p_0060m_TP03_POMM.csv"
        assert median_row["mean_TP"] == "TP04"
        assert median_row["mean_PeakFlow"] == 2
        assert median_row["mean_internalName"] == "Scenario_01p_0060m_TP04"
        assert median_row["mean_file"] == "Scenario_01p_0060m_TP04_POMM.csv"
        assert mean_row["internalName"] == median_row["mean_internalName"]
        assert mean_row["file"] == median_row["mean_file"]


@pytest.mark.parametrize(
    ("values", "expected_median", "expected_count", "expected_status"),
    [
        ([2.0, float("nan"), float("nan")], 2.0, 1, "PARTIAL"),
        ([1.0, 2.0, float("nan")], 2.0, 2, "PARTIAL"),
        ([2.0, float("inf"), 4.0], 4.0, 2, "PARTIAL"),
        ([0.0, 0.0, 0.0], 0.0, 3, "OK"),
    ],
)
def test_missing_infinite_and_valid_zero_members(
    values: list[float], expected_median: float, expected_count: int, expected_status: str
) -> None:
    group = _events(values)
    median = find_aep_dur_median(group).iloc[0]
    assert median["MedianAbsMax"] == expected_median
    assert median["count_TP"] == expected_count
    assert median["count_unusable_TP"] == len(values) - expected_count
    assert median["tp_population_status"] == expected_status
    maximum = find_aep_dur_max(group).iloc[0]
    assert maximum["count_TP"] == expected_count
    assert maximum["count_unusable_TP"] == len(values) - expected_count


def test_all_invalid_bin_never_governs_or_claims_complete_population() -> None:
    group = _events([float("nan"), float("inf"), float("-inf")])
    median = find_aep_dur_median(group).iloc[0]
    assert pd.isna(median["MedianAbsMax"])
    assert median["count_TP"] == 0
    assert median["count_unusable_TP"] == 3
    assert median["tp_population_status"] == "UNUSABLE"
    assert find_aep_median_max(find_aep_dur_median(group)).empty
    assert find_aep_mean_max(find_aep_dur_mean(group)).empty
    assert find_aep_dur_max(group).empty


def test_unequal_duration_tp_counts_remain_event_counts_in_final_tables() -> None:
    group = pd.concat([_events([1, 3, 5], "0060m"), _events([4, 6], "0120m")], ignore_index=True)
    duration_max = find_aep_dur_max(group)
    assert len(duration_max) == 2
    assert set(duration_max["count_TP"].tolist()) == {2, 3}
    assert set(duration_max["count_TP_aep"].tolist()) == {5}
    assert set(duration_max["count_duration"].tolist()) == {2}
    final_max = find_aep_max(duration_max).iloc[0]
    assert final_max["count_TP_aep"] == 5
    assert final_max["count_duration"] == 2

    duration_median = find_aep_dur_median(group)
    assert set(duration_median["count_TP_aep"].tolist()) == {5}
    assert set(duration_median["count_duration"].tolist()) == {2}
    final_median = find_aep_median_max(duration_median).iloc[0]
    assert final_median["MedianAbsMax"] == 6
    assert final_median["count_TP_aep"] == 5
    assert final_median["count_duration"] == 2

    final_mean = find_aep_mean_max(find_aep_dur_mean(group)).iloc[0]
    assert final_mean["mean_PeakFlow"] == 4
    assert final_mean["count_TP_aep"] == 5
    assert final_mean["count_duration"] == 2


def test_workbooks_preserve_counts_selected_run_and_dictionary(tmp_path: Path) -> None:
    group = pd.concat([_events([0, 8, float("nan")], "0060m"), _events([3, 3], "0120m")], ignore_index=True)
    save_peak_report_median(group, script_directory=tmp_path, timestamp="wp03")
    save_peak_report_mean(group, script_directory=tmp_path, timestamp="wp03")

    for suffix, duration_sheet, sheet, statistic, expected_duration, expected_peak in (
        ("_med_peaks.xlsx", "aep-dur-max", "aep-max", "MedianAbsMax", "0060m", 8),
        ("_mean_peaks.xlsx", "aep-dur-mean", "aep-mean-max", "mean_PeakFlow", "0120m", 3),
    ):
        workbook_path = tmp_path / f"wp03{suffix}"
        assert workbook_path.is_file()
        with pd.ExcelFile(workbook_path) as workbook:
            assert workbook.sheet_names == [duration_sheet, sheet, "POMM", "data-dictionary"]
            reported = pd.read_excel(workbook, sheet_name=sheet)
            dictionary = pd.read_excel(workbook, sheet_name="data-dictionary")
            per_duration = pd.read_excel(workbook, sheet_name=duration_sheet)
        assert len(reported) == 1
        assert reported.iloc[0]["count_TP_aep"] == 4
        assert reported.iloc[0]["count_duration"] == 2
        assert reported.iloc[0]["duration_text"] == expected_duration
        assert reported.iloc[0][statistic] == expected_peak
        assert pd.notna(reported.iloc[0]["internalName"])
        assert {"count_TP_aep", "count_duration", "internalName"}.issubset(set(dictionary["column"]))
        metadata = dictionary[dictionary["sheet"].eq("metadata")].set_index("column")["description"]
        assert f"Maximum {statistic} across durations" in str(metadata["Critical duration ranking"])
        assert "including zeroes" in str(metadata["Population"])
        assert "TP number, TP label, run name and file" in str(metadata["Representative value ties"])
        if statistic == "mean_PeakFlow":
            # The 60-minute arithmetic mean is larger, while its adopted peak is smaller.
            assert per_duration["mean_including_zeroes"].tolist() == [4, 3]
            assert per_duration["mean_excluding_zeroes"].tolist() == [8, 3]
            assert per_duration["mean_PeakFlow"].tolist() == [0, 3]
            assert "Equal distances select the lower value" in str(metadata["Representative event"])
        else:
            assert "upper-middle rank" in str(metadata["Representative event"])


@pytest.mark.parametrize(
    ("choice", "expected_peak", "expected_tp"),
    [
        ("nearest_upper", 8, "TP02"),
        ("at_or_above", 8, "TP02"),
        ("at_or_below", 0, "TP01"),
    ],
)
def test_configured_mean_representative_changes_only_the_selected_event(
    choice: params.MeanRepresentative, expected_peak: float, expected_tp: str
) -> None:
    result = find_aep_dur_mean(_events([0, 8, float("nan")]), mean_representative=choice).iloc[0]
    assert result["mean_including_zeroes"] == 4
    assert result["mean_excluding_zeroes"] == 8
    assert result["mean_PeakFlow"] == expected_peak
    assert result["mean_TP"] == expected_tp
    assert result["file"] == f"Scenario_01p_0060m_{expected_tp}_POMM.csv"
    assert result["count_TP"] == 2


def test_mean_workbook_can_rank_by_the_calculated_inclusive_mean(tmp_path: Path) -> None:
    group = pd.concat([_events([0, 8], "0060m"), _events([3, 3], "0120m")], ignore_index=True)
    save_peak_report_mean(
        group,
        script_directory=tmp_path,
        timestamp="calculated",
        mean_representative="at_or_below",
        critical_ranking=params.RANK.STATISTIC,
    )
    with pd.ExcelFile(tmp_path / "calculated_mean_peaks.xlsx") as workbook:
        report = pd.read_excel(workbook, sheet_name="aep-mean-max")
        dictionary = pd.read_excel(workbook, sheet_name="data-dictionary")
    assert report["duration_text"].tolist() == ["0060m"]
    assert report["mean_including_zeroes"].tolist() == [4]
    assert report["mean_PeakFlow"].tolist() == [0]
    metadata = dictionary[dictionary["sheet"].eq("metadata")].set_index("column")["description"]
    assert "at or below" in str(metadata["Representative event"])
    assert "Maximum mean_including_zeroes across durations" in str(metadata["Critical duration ranking"])


def test_median_workbook_can_rank_by_the_lower_middle_observation(tmp_path: Path) -> None:
    group = pd.concat([_events([0, 8], "0060m"), _events([3, 3], "0120m")], ignore_index=True)
    save_peak_report_median(group, script_directory=tmp_path, timestamp="lower", median_rank=params.MIDDLE.LOWER_MIDDLE)
    with pd.ExcelFile(tmp_path / "lower_med_peaks.xlsx") as workbook:
        durations = pd.read_excel(workbook, sheet_name="aep-dur-max")
        report = pd.read_excel(workbook, sheet_name="aep-max")
        dictionary = pd.read_excel(workbook, sheet_name="data-dictionary")
    assert durations["MedianAbsMax"].tolist() == [0, 3]
    assert durations["median_TP"].tolist() == ["TP01", "TP01"]
    assert report["duration_text"].tolist() == ["0120m"]
    metadata = dictionary[dictionary["sheet"].eq("metadata")].set_index("column")["description"]
    assert "Lower-middle finite AbsMax (fifth" in str(metadata["Duration statistic"])
    assert "lower-middle rank" in str(metadata["Representative event"])
