"""Selection settings keep the reported response and its source event together."""

from typing import Literal

import pandas as pd
import pytest

from ryan_library.functions import ensemble_settings as params
from ryan_library.functions.pandas.median_calc import (
    middle_position,
    nearest_mean_position,
    review_closure_events,
    summarise_duration_statistics,
)


def test_rank_choices_normalise_and_fail_before_selection() -> None:
    assert params.MIDDLE(" Lower_Middle ") is params.MIDDLE.LOWER_MIDDLE
    assert middle_position(10, "lower_middle") == 4
    assert middle_position(10) == 5
    assert middle_position(9, params.MIDDLE.LOWER_MIDDLE) == middle_position(9)
    with pytest.raises(ValueError, match="lower_middle"):
        params.MIDDLE("midpoint")


def test_directional_rules_are_distinct_from_tie_breaks() -> None:
    values = pd.Series([0, 1, 8])
    assert nearest_mean_position(values, mean_representative="nearest_upper") == 1
    assert nearest_mean_position(values, mean_representative=params.MEAN.AT_OR_ABOVE) == 2
    assert nearest_mean_position(pd.Series([0, 7, 8]), mean_representative="at_or_below") == 0
    assert nearest_mean_position(pd.Series([0.1] * 3), mean_representative="at_or_above") == 0


def test_mean_ties_keep_first_duplicate_source_and_inclusive_statistic() -> None:
    frame = pd.DataFrame({"Q": [8, 0, 8, 0], "TP": [4, 2, 3, 1], "Duration": 60, "file": list("dbca")})
    low = summarise_duration_statistics(frame, "Q", "TP", "Duration")
    high = summarise_duration_statistics(frame, "Q", "TP", "Duration", mean_representative="nearest_upper")
    assert low.get("mean_including_zeroes") == high.get("mean_including_zeroes") == 4
    assert (low.get("mean_PeakFlow"), low.get("mean_file")) == (0, "a")
    assert (high.get("mean_PeakFlow"), high.get("mean_file")) == (8, "c")


@pytest.mark.parametrize("model", ["RORB", "TUFLOW"])
def test_review_uses_configured_rank_for_duration_and_event(model: Literal["RORB", "TUFLOW"]) -> None:
    frame = pd.DataFrame(
        {
            "out_path": "A",
            "Location": "01",
            "ThresholdFlow": 1,
            "AEP": "1%",
            "Duration": [60, 60, 120, 120],
            "TP": ["01", "02", "01", "02"],
            "Duration_Exceeding": [0, 8, 3, 4],
        }
    )
    assert review_closure_events(frame, model=model)["selected_event"].tolist() == [False, True, False, False]
    lower = review_closure_events(frame, model=model, median_rank="lower_middle")
    assert lower["selected_event"].tolist() == [False, False, True, False]


def test_none_and_midpoint_ties() -> None:
    defaults = params.policy(
        "median",
        "none",
        default_statistic="mean",
        default_representative="nearest_lower",
        default_ranking="representative",
    )
    assert defaults.critical_ranking == params.RANK.STATISTIC
    for rule, value in [(params.REP.NEAREST_LOWER, 0.1), (params.REP.NEAREST_UPPER, 0.2)]:
        policy = params.Policy(params.STAT.MEDIAN, rule, params.RANK.STATISTIC)
        assert policy.summarise([0.2, 0.1]).selected_value == value
