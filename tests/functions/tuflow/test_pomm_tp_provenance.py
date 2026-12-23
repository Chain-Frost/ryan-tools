"""Keep POMM coverage and adopted-event identity aligned on the source rows."""

import pandas as pd
import pytest

from ryan_library.functions import ensemble_settings as params
from ryan_library.functions.tuflow import culvert_peaks
from ryan_library.functions.tuflow import pomm_statistics as pomm

MEAN_UPPER = params.Policy(params.STAT.MEAN, params.REP.NEAREST_UPPER, params.RANK.STATISTIC)


def _events() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "aep_text": ["01p", "01p"],
            "duration_text": ["0060m", "0060m"],
            "Location": ["Outlet", "Outlet"],
            "Type": ["Flow", "Flow"],
            "trim_runcode": ["Run", "Run"],
            "tp_text": ["Project East", None],
            "tp_numeric": [1, 2],
            "AbsMax": [1.0, 3.0],
            "internalName": ["Run", "Run"],
            "file": ["Run_POMM.csv", "Run_POMM.csv"],
        }
    )


@pytest.mark.parametrize("text_available", [True, False])
def test_numeric_tp_fallback_agrees_with_membership_for_single_named_and_preset(text_available: bool) -> None:
    data = _events()
    if not text_available:
        data = data.drop(columns="tp_text")
    plan = ["Project East" if text_available else "TP01", "TP02"]
    explicit = pomm.select_pomm_peaks(data, MEAN_UPPER, expected_tps=plan).durations.iloc[0]
    named = pomm.compare_pomm_peaks(data, {"upper": MEAN_UPPER}, expected_tps=plan)["upper"].durations.iloc[0]
    mean = pomm.find_aep_dur_mean(data, mean_representative=params.MEAN.NEAREST_UPPER, expected_tps=plan).iloc[0]
    median = pomm.find_aep_dur_median(data, expected_tps=plan).iloc[0]

    for row, identity in (
        (explicit, "representative_TP"),
        (named, "representative_TP"),
        (mean, "mean_TP"),
        (median, "median_TP"),
    ):
        assert row[identity] == "TP02"
        assert row["tp_membership_status"] == "MATCHED"
        assert row["count_total"] == row["count_TP"] == row["count_distinct_TP"] == 2


def test_all_unusable_tps_report_membership_but_never_produce_a_peak() -> None:
    unusable = _events().assign(AbsMax=[float("nan"), float("inf")], tp_text=None, tp_numeric=[2, 2])
    expected = ["TP01", "TP02"]
    result = pomm.select_pomm_peaks(unusable, MEAN_UPPER, expected_tps=expected)
    row = result.durations.iloc[0]
    assert row["count_total"] == 2
    assert row["count_TP"] == 0
    assert row["count_distinct_TP"] == 1
    assert row["tp_membership_warning"] == "duplicate TP02; missing TP01"
    assert pd.isna(row["representative_TP"])
    assert result.critical.empty
    assert pomm.find_aep_dur_max(unusable, expected_tps=expected).empty
    assert pomm.find_aep_max(pomm.find_aep_dur_max(unusable, expected_tps=expected)).empty
    assert pomm.find_aep_mean_max(pomm.find_aep_dur_mean(unusable, expected_tps=expected)).empty
    assert pomm.find_aep_median_max(pomm.find_aep_dur_median(unusable, expected_tps=expected)).empty

    zero = _events().assign(duration_text="0090m", AbsMax=0.0, tp_text=None)
    mixed = pd.concat([unusable, zero], ignore_index=True)
    maxima = pomm.find_aep_dur_max(mixed, expected_tps=expected)
    assert maxima["duration_text"].tolist() == ["0090m"]
    winner = pomm.find_aep_max(maxima).iloc[0]
    assert winner["AbsMax"] == 0
    assert winner["count_duration_unusable"] == 1
    assert winner["tp_coverage_warning"] == "0060m: duplicate TP02; missing TP01"


def test_selected_path_is_from_the_adopted_file_even_when_basenames_match() -> None:
    data = _events().assign(
        tp_numeric=1,
        tp_text="TP01",
        AbsMax=2.0,
        path=["project/b/Run_POMM.csv", "project/a/Run_POMM.csv"],
        rel_path=["b/Run_POMM.csv", "a/Run_POMM.csv"],
        directory_path=["project/b", "project/a"],
    )
    for source in (data, data.iloc[::-1]):
        explicit = pomm.select_pomm_peaks(source, MEAN_UPPER).critical.iloc[0]
        mean = pomm.find_aep_mean_max(pomm.find_aep_dur_mean(source)).iloc[0]
        median = pomm.find_aep_median_max(pomm.find_aep_dur_median(source)).iloc[0]
        for row, folder in ((explicit, "a"), (mean, "a"), (median, "b")):
            assert row["file"] == "Run_POMM.csv"
            assert row["path"] == f"project/{folder}/Run_POMM.csv"
            assert row["rel_path"] == f"{folder}/Run_POMM.csv"
            assert row["directory_path"] == f"project/{folder}"


@pytest.mark.parametrize("labels", [None, ["TP01", None], ["TP01", "02"]])
def test_culvert_and_maximum_rows_retain_the_matched_tp(labels: list[str | None] | None) -> None:
    data = _events().drop(columns="tp_text").assign(**{"Chan ID": "C01", "Q": [1.0, 3.0]})
    if labels is not None:
        data["tp_text"] = labels
    expected = "02" if labels and labels[1] else "TP02"
    plan = ["TP01", "TP02"]
    maximum = pomm.find_aep_max(pomm.find_aep_dur_max(data, expected_tps=plan)).iloc[0]
    named = culvert_peaks.compare_culvert_peaks(data, {"selected": MEAN_UPPER}, expected_tps=plan)["selected"]
    preset = culvert_peaks.find_culvert_aep_dur_mean(
        data, mean_representative=params.MEAN.NEAREST_UPPER, expected_tps=plan
    ).iloc[0]
    assert maximum["tp_text"] == expected
    for row in (named.durations.iloc[0], named.critical.iloc[0], preset):
        assert row["tp_membership_status"] == "MATCHED"
        assert row["adopted_Q"] == 3
        assert row["adopted_tp_text"] == expected
    assert ("tp_text" in data) == (labels is not None)
    if labels is not None:
        assert data["tp_text"].fillna("").tolist() == [value or "" for value in labels]
