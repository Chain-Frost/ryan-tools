"""Cross-product checks against hand-calculated ten-member storm bins."""

from pathlib import Path

import pandas as pd
import pytest

from ryan_library.functions import ensemble_settings as params
from ryan_library.functions.pandas.median_calc import summarise_closure_group
from ryan_library.functions.tuflow import pomm_utils
from ryan_library.orchestrators.tuflow import tuflow_culverts_mean as culverts

PEAKS = [0, 1, 2, 3, 4, 8, 9, 10, 11, 32]
# Calculated value, followed by nearest lower/upper, at or below/above and both middle ranks.
EXPECTED = {
    "mean": (8, 8, 8, 8, 8, 4, 8),
    "median": (6, 4, 8, 4, 8, 4, 8),
    "median_lower": (4, 4, 4, 4, 4, 4, 8),
    "median_upper": (8, 8, 8, 8, 8, 4, 8),
}
RULES = ("nearest_lower", "nearest_upper", "at_or_below", "at_or_above", "lower_middle", "upper_middle")


def _inputs() -> pd.DataFrame:
    values = PEAKS + [5] * 10
    durations = ["0060m"] * 10 + ["0120m"] * 10
    labels = [f"TP{i:02}" for i in range(1, 11)] * 2
    return pd.DataFrame(
        {
            "duration_text": durations,
            "Duration": durations,
            "aep_text": "1p",
            "Location": "A",
            "Type": "Flow",
            "trim_runcode": "test",
            "Chan ID": "C1",
            "Q": values,
            "AbsMax": values,
            "Duration_Exceeding": values,
            "TP": labels,
            "tp_text": labels,
            "V": [v * 2 for v in values],
        }
    )


@pytest.mark.parametrize("stat", list(params.STAT))
@pytest.mark.parametrize("rep", list(params.REP))
@pytest.mark.parametrize("rank", list(params.RANK))
def test_peak_controls(stat: params.STAT, rep: params.REP, rank: params.RANK) -> None:
    if rep == params.REP.NONE and rank == params.RANK.REPRESENTATIVE:
        with pytest.raises(ValueError, match="none"):
            params.Policy(stat, rep, rank)
        return
    policy = params.Policy(stat, rep, rank)
    frame = _inputs()
    target, *events = EXPECTED[stat]
    adopted = None if rep == params.REP.NONE else events[RULES.index(rep)]
    score = target if rank == params.RANK.STATISTIC else adopted
    assert score is not None
    expected = "0060m" if score > 5 else "0120m"

    rows = pomm_utils.selection_rows(frame, policy)
    peak = pomm_utils.find_aep_mean_max(rows, use_selection=True)
    assert rows.iloc[0]["statistic_value"] == target
    assert peak.iloc[0]["duration_text"] == expected

    bins, result = culverts.select_culvert_peaks(frame, policy)
    assert bins.iloc[0]["statistic_Q"] == target
    assert result.iloc[0]["duration_text"] == expected
    closure = summarise_closure_group(frame, policy=policy)
    assert closure.duration == expected
    assert closure.central_value == (target if expected == "0060m" else 5)
    if adopted is None:
        assert pd.isna(rows.iloc[0]["representative_TP"])
        assert pd.isna(bins.iloc[0]["adopted_Q"])
        assert closure.representative_tp is pd.NA
    else:
        assert rows.iloc[0]["representative_value"] == adopted
        assert bins.iloc[0]["adopted_V"] == adopted * 2
        assert bins.iloc[0]["adopted_tp_text"] == rows.iloc[0]["representative_TP"]


@pytest.mark.parametrize("preset", ["mean", "median"])
def test_both_pomm_exporters_use_requested_measure(tmp_path: Path, preset: str) -> None:
    policy = params.policy(
        "median", "nearest_lower", "representative", default_statistic="mean", default_representative="none"
    )
    export = pomm_utils.save_peak_report_mean if preset == "mean" else pomm_utils.save_peak_report_median
    export(_inputs(), tmp_path, "test", selection=policy)
    path = tmp_path / "test_selection_peaks.xlsx"
    with pd.ExcelFile(path) as book:
        row = pd.read_excel(book, sheet_name="aep-selection-max").iloc[0]
        assert row["duration_text"] == "0120m"
        assert row["statistic_value"] == row["representative_value"] == 5
        assert policy.describe() in pd.read_excel(book, sheet_name="data-dictionary").to_numpy()


@pytest.mark.parametrize("product", ["pomm", "culvert"])
def test_comparison_uses_one_load_and_matches_single_policies(tmp_path: Path, product: str) -> None:
    from unittest.mock import Mock, patch

    from ryan_library.orchestrators.tuflow import pomm_max_items

    frame = pd.concat([_inputs(), _inputs().iloc[[0]]], ignore_index=True)
    frame.loc[len(frame) - 1, ["Q", "AbsMax"]] = float("nan")
    original = frame.copy(deep=True)
    selections = {
        "midpoint": params.Policy(params.STAT.MEDIAN, params.REP.NONE, params.RANK.STATISTIC),
        "lower-event": params.Policy(params.STAT.MEDIAN, params.REP.LOWER_MIDDLE, params.RANK.REPRESENTATIVE),
    }

    if product == "pomm":
        comparison = pomm_utils.compare_pomm_peaks(frame, selections)
        for name, policy in selections.items():
            durations = pomm_utils.selection_rows(frame, policy)
            pd.testing.assert_frame_equal(comparison[name].durations, durations)
            pd.testing.assert_frame_equal(
                comparison[name].critical, pomm_utils.find_aep_mean_max(durations, use_selection=True)
            )
        with patch.object(pomm_max_items, "aggregated_from_paths", return_value=frame) as load:
            assert pomm_max_items.export_mean_peak_report(
                script_directory=tmp_path, selections=selections, include_pomm=True, use_live_dashboard=False
            )
            load.assert_called_once()
    else:
        comparison = culverts.compare_culvert_peaks(frame, selections)
        for name, policy in selections.items():
            durations, critical = culverts.select_culvert_peaks(frame, policy)
            pd.testing.assert_frame_equal(comparison[name].durations, durations)
            pd.testing.assert_frame_equal(comparison[name].critical, critical)
        collection = Mock(processors=[object()])
        collection.combine_1d_maximums.return_value = frame
        with patch.object(culverts, "bulk_read_and_merge_tuflow_csv", return_value=collection) as load:
            assert culverts.run_culvert_mean_report(
                script_directory=tmp_path, selections=selections, export_raw=True, use_live_dashboard=False
            )
            load.assert_called_once()
            collection.combine_1d_maximums.assert_called_once()

    pd.testing.assert_frame_equal(frame, original)
    assert list(comparison) == list(selections)
    (workbook,) = tmp_path.glob(f"*_{product}_comparison_peaks.xlsx")
    with pd.ExcelFile(workbook) as book:
        keys = pd.read_excel(book, sheet_name="selections")
        assert keys["selection_name"].tolist() == ["midpoint", "lower-event"]
        assert keys["critical_ranking"].tolist() == ["statistic", "representative"]
        durations_sheet = pd.read_excel(book, sheet_name="aep-duration")
        critical_sheet = pd.read_excel(book, sheet_name="critical-duration")
        assert len(durations_sheet) == 4
        assert critical_sheet["selection_name"].tolist() == list(selections)
        assert critical_sheet["duration_text"].tolist() == ["0060m", "0120m"]
        assert len(pd.read_excel(book, sheet_name="raw-peaks")) == len(frame)


def test_comparison_settings_validate_and_respect_cli_precedence() -> None:
    configured = [("mean", "mean", "none", "statistic")]
    override = [("median", "median", "upper_middle", "representative")]
    assert list(params.comparison_policies(configured, override, single_override=False)) == ["median"]
    assert list(params.comparison_policies(configured, None, single_override=False)) == ["mean"]
    assert params.comparison_policies(configured, None, single_override=True) == {}
    with pytest.raises(ValueError, match="single-selection"):
        params.comparison_policies(configured, override, single_override=True)
    with pytest.raises(ValueError, match="distinct"):
        params.comparison_policies(
            configured, [*configured, ("Mean", "median", "none", "statistic")], single_override=False
        )
