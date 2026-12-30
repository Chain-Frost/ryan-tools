"""Engineering controls for selection, source identity and reuse across peak reports."""

from math import ulp
from unittest.mock import patch

import pandas as pd
import pytest

from ryan_library.functions import ensemble_settings as params
from ryan_library.functions.ensemble_statistics import summarise_ensemble
from ryan_library.functions.tuflow import culvert_peaks as culverts
from ryan_library.functions.tuflow import pomm_statistics as pomm
from ryan_library.functions.tuflow.peak_membership import tp_schedule

PLAN = [f"TP{i:02}" for i in range(1, 11)]
LOWER = params.Policy(params.STAT.MEAN, params.REP.NEAREST_LOWER, params.RANK.REPRESENTATIVE)


def _events(*bins: list[float]) -> pd.DataFrame:
    rows = [
        {
            "aep_text": "01p",
            "duration_text": f"{duration:05}m",
            "trim_runcode": "Run",
            "Chan ID": "C1",
            "Location": "Outlet",
            "Type": "Flow",
            "internalName": f"Run_{duration}_TP{index:02}",
            "tp_text": f"TP{index:02}",
            "AbsMax": q,
            "Q": q,
            "V": float(index),
            "DS_h": 100 - index,
            "US_h": 110 + index,
        }
        for duration, values in zip((60, 90, 120), bins, strict=False)
        for index, q in enumerate(values, 1)
    ]
    return pd.DataFrame(rows)


@pytest.mark.parametrize(("low", "high", "other"), [(0.3, 0.9, 0.5), (0.1, 1.1, 0.7)])
@pytest.mark.parametrize("rule", [params.MEAN.NEAREST_LOWER, params.MEAN.NEAREST_UPPER])
@pytest.mark.parametrize("ranking", list(params.RANK))
def test_midpoint_storm_and_linked_fields(
    low: float, high: float, other: float, rule: params.MEAN, ranking: params.RANK
) -> None:
    data = _events([low] * 5 + [high] * 5, [other] * 10).sample(frac=1, random_state=7)
    policy = params.Policy(params.STAT.MEAN, params.REP(rule), ranking)
    adopted = low if rule == params.MEAN.NEAREST_LOWER else high
    first_wins = (0.6 if ranking == params.RANK.STATISTIC else adopted) > other
    minutes = 60 if first_wins else 90
    index = 6 if first_wins and adopted == high else 1
    run = f"Run_{minutes}_TP{index:02}"
    flow = adopted if first_wins else other
    preset = pomm.find_aep_dur_mean(data, mean_representative=rule)
    assert preset.iloc[0]["mean_PeakFlow"] == adopted
    assert preset.iloc[0]["mean_including_zeroes"] == pytest.approx(0.6)
    critical = pomm.find_aep_mean_max(preset, critical_ranking=ranking).iloc[0]
    assert critical["internalName"] == run
    assert critical["mean_PeakFlow"] == flow
    for report in (pomm.select_pomm_peaks(data, policy), pomm.compare_pomm_peaks(data, {"trial": policy})["trial"]):
        peak = report.critical.iloc[0]
        assert peak["internalName"] == run
        assert peak["representative_value"] == flow
        assert peak["duration_text"] == f"{minutes:05}m"
    legacy = culverts.find_culvert_aep_dur_mean(data, mean_representative=rule)
    for table in (
        culverts.find_culvert_aep_mean_max(legacy, critical_ranking=ranking),
        culverts.select_culvert_peaks(data, policy)[1],
        culverts.compare_culvert_peaks(data, {"trial": policy})["trial"].critical,
    ):
        peak = table.iloc[0]
        assert peak["adopted_internalName"] == run
        assert peak["adopted_Q"] == flow
        assert (peak["adopted_V"], peak["adopted_DS_h"], peak["adopted_US_h"]) == (index, 100 - index, 110 + index)


def test_roundoff_allowance_is_limited_to_the_midpoint() -> None:
    narrow = [1.0, 1.0, 1.0, 1.0 + 4 * ulp(1.0)]
    assert summarise_ensemble(narrow, statistic="mean", representative="nearest_upper").index == 0
    with pytest.raises(ValueError, match="Multiple nearest"):
        summarise_ensemble([0.1, 0.2], statistic="mean", representative="nearest")
    # Two outer observations shift a real mean past the midpoint by much less than display precision.
    for delta, closer in [(1e-12, 0.9), (-1e-12, 0.3)]:
        values = [0.0, 0.3, 0.9, 1.2 + delta, float("nan")]
        for rule in ("nearest_lower", "nearest_upper"):
            summary = summarise_ensemble(
                values, statistic="mean", representative=params.MEAN(rule).value, missing="exclude"
            )
            assert summary.selected_value == closer
            assert (summary.count, summary.excluded) == (4, 1)


def test_duplicate_tp_cannot_replace_a_missing_member_even_when_the_count_is_ten() -> None:
    data = _events([1.0] * 10, [2.0] * 10, [1.0] * 10)
    valid = pomm.select_pomm_peaks(data, LOWER, expected_tps=PLAN).critical.iloc[0]
    assert valid["findings_status"] == "OK"
    assert valid["tp_membership_status"] == "MATCHED"
    assert pomm.selection_rows(data, LOWER).iloc[1]["tp_membership_status"] == "UNCHECKED"
    data.loc[19, "tp_text"] = "09"
    preset = pomm.find_aep_dur_mean(data, expected_tps=PLAN)
    explicit = pomm.select_pomm_peaks(data, LOWER, expected_tps=PLAN)
    for critical in (pomm.find_aep_mean_max(preset), explicit.critical):
        assert critical.iloc[0]["findings_status"] == "WARNING"
        assert "duplicate TP09" in critical.iloc[0]["tp_bin_warning"]
    for table in (
        preset,
        pomm.find_aep_dur_max(data, expected_tps=PLAN),
        explicit.durations,
        culverts.find_culvert_aep_dur_mean(data, expected_tps=PLAN),
        culverts.select_culvert_peaks(data, LOWER, expected_tps=PLAN)[0],
    ):
        row = table.iloc[1]
        assert row["count_total"] == row.get("count_TP", row.get("count")) == 10
        assert row["count_distinct_TP"] == 9
        assert row["tp_membership_status"] == "WARNING"
        assert row["tp_membership_warning"] == "duplicate TP09; missing TP10"
    unchecked = pomm.select_pomm_peaks(data, LOWER)
    assert unchecked.critical.iloc[0]["findings_status"] == "WARNING"
    assert unchecked.durations.iloc[1]["tp_membership_warning"] == "duplicate TP09"


def test_membership_precedes_hydraulic_filter_and_keeps_other_scenarios_separate() -> None:
    data = _events([0.0, float("nan"), 1.0])
    data.loc[2, "tp_text"] = "TP04"
    combined = pd.concat([data, data.assign(trim_runcode="second")], ignore_index=True)
    for frame in (
        pomm.find_aep_dur_median(combined, expected_tps=PLAN[:3]),
        culverts.find_culvert_aep_dur_median(combined, expected_tps=PLAN[:3]),
    ):
        assert len(frame) == 2
        assert frame["count_distinct_TP"].tolist() == [3, 3]
        assert frame["tp_population_status"].tolist() == ["PARTIAL", "PARTIAL"]
        assert frame["tp_membership_warning"].tolist() == ["missing TP03; unexpected TP04"] * 2
    for invalid in ([], [" "], ["1", "TP01"], "TP01"):
        with pytest.raises(ValueError, match="distinct"):
            tp_schedule(invalid)


def test_multiple_selections_prepare_each_primary_group_once() -> None:
    frame = _events([0.0, 0.3, 0.9], [float("nan"), 0.5], [float("nan")])
    selections = {
        stat.value: params.Policy(stat, params.REP.NEAREST_LOWER, params.RANK.STATISTIC) for stat in params.STAT
    }
    with (
        patch.object(pomm, "finite_sorted_rows", wraps=pomm.finite_sorted_rows) as prepared,
        patch(
            "ryan_library.functions.ensemble_statistics._population", side_effect=AssertionError("Repeated preparation")
        ),
    ):
        pomm_results = pomm.compare_pomm_peaks(frame, selections)
        assert prepared.call_count == 3
    with (
        patch.object(culverts, "finite_sorted_rows", wraps=culverts.finite_sorted_rows) as prepared,
        patch(
            "ryan_library.functions.ensemble_statistics._population", side_effect=AssertionError("Repeated preparation")
        ),
    ):
        culvert_results = culverts.compare_culvert_peaks(frame, selections)
        assert prepared.call_count == 3
    for name, policy in selections.items():
        single = pomm.select_pomm_peaks(frame, policy)
        pd.testing.assert_frame_equal(single.durations, pomm_results[name].durations)
        pd.testing.assert_frame_equal(single.critical, pomm_results[name].critical)
        durations, critical = culverts.select_culvert_peaks(frame, policy)
        pd.testing.assert_frame_equal(durations, culvert_results[name].durations)
        pd.testing.assert_frame_equal(critical, culvert_results[name].critical)


def test_ranked_median_tied_duration_preserves_source_and_masks_infinite_velocity() -> None:
    frame = _events([1.0, 2.0], [2.0, 1.0])
    frame.loc[1, "V"] = float("inf")
    policy = params.Policy(params.STAT.MEDIAN_UPPER, params.REP.UPPER_MIDDLE, params.RANK.STATISTIC)
    explicit = pomm.select_pomm_peaks(frame, policy).critical
    preset = pomm.find_aep_median_max(pomm.find_aep_dur_median(frame))
    assert preset.iloc[0]["internalName"] == explicit.iloc[0]["internalName"] == "Run_60_TP02"
    _, peak = culverts.select_culvert_peaks(frame, policy)
    assert peak.iloc[0]["adopted_internalName"] == "Run_60_TP02"
    assert pd.isna(peak.iloc[0]["adopted_V"])


def test_default_mean_tie_and_linked_event_survive_reordering() -> None:
    # Five peaks each at 2 and 6 m³/s give exactly 4. Reordering cannot
    # change the first source TP after the report's stable identity sort.
    data = _events([2.0, 6.0] * 5)
    for frame in (data, data.iloc[::-1]):
        peak = pomm.find_aep_dur_mean(frame).iloc[0]
        crossing = culverts.find_culvert_aep_dur_mean(frame).iloc[0]
        assert peak["mean_including_zeroes"] == crossing["mean_Q"] == 4.0
        assert peak["mean_PeakFlow"] == crossing["adopted_Q"] == 2.0
        assert peak["internalName"] == crossing["adopted_internalName"] == "Run_60_TP01"
        assert (crossing["adopted_V"], crossing["adopted_DS_h"], crossing["adopted_US_h"]) == (1, 99, 111)
