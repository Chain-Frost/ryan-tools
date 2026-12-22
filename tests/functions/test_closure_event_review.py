"""Match event evidence to the shared closure statistic and retained source labels."""

from collections.abc import Callable
from typing import Literal

import pandas as pd
import pytest

from ryan_library.functions import ensemble_settings as params
from ryan_library.functions.pandas.median_calc import review_closure_events
from ryan_library.functions.tuflow.closure_durations_functions import summarise_results
from ryan_library.orchestrators.rorb.closure_durations import _summarise_results  # pyright: ignore[reportPrivateUsage]


def _events() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "out_path": "project",
            "Location": "001",
            "AEP": "1 in 2",
            "ThresholdFlow": 0.75,
            "Duration": [60, 60, 60, 120, 120, 120, 180, None],
            "TP": ["03", "01", "02", "04", "05", "06", "07", "08"],
            "Duration_Exceeding": [2.0, 2.0, 0, 0, 2.0, 3.0, float("inf"), 4.0],
            "id": list("abcdefgh"),
        },
        index=[0, 0, 0, 1, 1, 1, 2, 2],
    )


def test_review_preserves_raw_events_and_existing_ties() -> None:
    source = _events()
    tuflow = review_closure_events(source, model="TUFLOW")
    rorb = review_closure_events(source, model="RORB")
    pd.testing.assert_frame_equal(tuflow[source.columns], source)
    assert tuflow.loc[tuflow["selected_event"], "id"].tolist() == ["b"]
    assert rorb.loc[rorb["selected_event"], "id"].tolist() == ["a"]
    assert tuflow.loc[tuflow["representative_tie"], "id"].tolist() == ["a", "b"]
    assert tuflow.loc[tuflow["critical_duration_tie"], "id"].tolist() == ["b", "e"]
    assert tuflow["selection_status"].tolist()[-2:] == ["unusable statistic", "missing duration"]
    result = summarise_results(source).iloc[0]
    assert result["Critical_Tp"] == "01"
    assert result["Critical_Duration"] == 60
    assert result["Central_Value"] == 2.0


def test_no_selection_for_invalid_and_isolate_scenarios() -> None:
    source = _events().iloc[:1]
    combined = pd.concat(
        [
            source.assign(trim_runcode="a"),
            source.assign(trim_runcode="b", Duration_Exceeding=0),
            source.assign(trim_runcode="c", Duration_Exceeding=float("nan")),
        ]
    )
    result = review_closure_events(combined, model="TUFLOW")
    assert result["selected_event"].tolist() == [True, True, False]
    assert not result["critical_duration_tie"].any()
    missing = source.assign(Location=None)
    assert review_closure_events(missing, model="RORB")["selection_status"].item() == "missing group key"
    assert review_closure_events(missing, model="TUFLOW")["selected_event"].item()
    assert review_closure_events(source.iloc[:0], model="TUFLOW").empty
    with pytest.raises(ValueError, match="selection columns"):
        review_closure_events(result, model="TUFLOW")


@pytest.mark.parametrize("model", ["RORB", "TUFLOW"])
@pytest.mark.parametrize(
    ("statistic", "representative", "ranking", "duration", "central", "tp", "observed", "rank_value"),
    [
        ("mean", "none", "statistic", 120, 11, None, None, 11),
        ("median", "upper_middle", "statistic", 120, 11, "03", 11, 11),
        ("median", "upper_middle", "representative", 60, 10, "03", 15, 15),
        ("mean", "nearest_lower", "representative", 120, 11, "01", 11, 11),
        ("mean", "nearest_upper", "representative", 60, 10, "03", 15, 15),
        ("median_lower", "at_or_above", "statistic", 120, 11, "01", 11, 11),
        ("median_upper", "lower_middle", "statistic", 60, 15, "02", 5, 15),
        ("mean", "at_or_below", "representative", 120, 11, "01", 11, 11),
    ],
)
def test_closure_report_separates_calculation_adoption_and_ranking(
    model: Literal["RORB", "TUFLOW"],
    statistic: params.Statistic,
    representative: params.Representative,
    ranking: params.CriticalRanking,
    duration: int,
    central: float,
    tp: str | None,
    observed: float | None,
    rank_value: float,
) -> None:
    source = _events().assign(
        Duration=[60] * 4 + [120] * 4,
        Duration_Exceeding=[0, 5, 15, 20, 11, 11, 11, 11],
        TP=["01", "02", "03", "04"] * 2,
    )
    summarise = summarise_results if model == "TUFLOW" else _summarise_results
    row = summarise(source, statistic=statistic, representative=representative, critical_ranking=ranking).iloc[0]
    assert row["Statistic"] == statistic
    assert row["Representative"] == representative
    assert row["Critical_Ranking"] == ranking
    assert row["Critical_Duration"] == duration
    assert row["Central_Value"] == central
    assert row["Critical_Ranking_Value"] == rank_value
    review = review_closure_events(
        source, model=model, statistic=statistic, representative=representative, critical_ranking=ranking
    )
    selected = review.loc[review["selected_event"]]
    if tp is None:
        assert pd.isna(row["Critical_Tp"])
        assert pd.isna(row["Closest_Tpcrit"])
        assert pd.isna(row["Closest_Value"])
        assert selected.empty
    else:
        assert row["Critical_Tp"] == row["Closest_Tpcrit"] == tp
        assert row["Closest_Value"] == observed
        assert list(selected[["Duration", "TP"]].itertuples(index=False, name=None)) == [(duration, tp)]


@pytest.mark.parametrize("summarise", [summarise_results, _summarise_results])
def test_closure_requires_an_event_for_representative_ranking(summarise: Callable[..., pd.DataFrame]) -> None:
    with pytest.raises(ValueError, match="representative=none"):
        summarise(_events(), representative="none", critical_ranking="representative")
