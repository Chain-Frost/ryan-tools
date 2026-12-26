"""Check custom TP identity and coverage beyond the governing duration."""

import pandas as pd
import pytest

from ryan_library.functions import ensemble_settings as params
from ryan_library.functions.tuflow import culvert_peaks as culvert
from ryan_library.functions.tuflow import pomm_statistics as pomm

_MEAN = params.Policy(params.STAT.MEAN, params.REP.NEAREST_LOWER, params.RANK.REPRESENTATIVE)
_PLAN = ["Pattern East", "Pattern West"]


def _inputs() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "aep_text": "01p",
                "duration_text": f"{minutes:05}m",
                "trim_runcode": "Run",
                "Chan ID": "C1",
                "Location": "Outlet",
                "Type": "Flow",
                "tp_text": tp,
                "AbsMax": flow,
                "Q": flow,
            }
            for minutes, flow in ((60, 1), (90, 2), (120, 1))
            for tp in _PLAN
        ]
    )


def test_notebook_schedule_and_custom_id_match_the_explicit_selection() -> None:
    rows = _inputs()
    explicit = pomm.select_pomm_peaks(rows, _MEAN, expected_tps=_PLAN).critical.iloc[0]
    preset = pomm.find_aep_mean_max(pomm.find_aep_dur_mean(rows, expected_tps=_PLAN)).iloc[0]
    assert explicit["findings_status"] == preset["findings_status"] == "OK"
    assert explicit["tp_coverage_status"] == preset["tp_coverage_status"] == "MATCHED"
    assert explicit["representative_TP"] == preset["mean_TP"] == "Pattern East"


@pytest.mark.parametrize("use_finite_values", [True, False])
def test_critical_coverage_includes_a_duplicate_at_a_nongoverning_duration(use_finite_values: bool) -> None:
    rows = _inputs()
    rows.loc[1, "tp_text"] = _PLAN[0]
    if not use_finite_values:
        rows.loc[[0, 1], ["AbsMax", "Q"]] = float("nan")

    for critical in (
        pomm.find_aep_max(pomm.find_aep_dur_max(rows, expected_tps=_PLAN)),
        pomm.find_aep_median_max(pomm.find_aep_dur_median(rows, expected_tps=_PLAN)),
        pomm.select_pomm_peaks(rows, _MEAN, expected_tps=_PLAN).critical,
        culvert.find_culvert_aep_mean_max(culvert.find_culvert_aep_dur_mean(rows, expected_tps=_PLAN)),
        culvert.select_culvert_peaks(rows, _MEAN, expected_tps=_PLAN)[1],
    ):
        peak = critical.iloc[0]
        assert peak["duration_text"] == "00090m"
        assert peak["tp_membership_status"] == "MATCHED"
        assert peak["tp_coverage_status"] == "WARNING"
        assert peak["tp_coverage_warning"] == "00060m: duplicate Pattern East; missing Pattern West"
