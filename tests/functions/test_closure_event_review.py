"""Match event evidence to the shared closure statistic and retained source labels."""

import pandas as pd
import pytest

from ryan_library.functions.pandas.median_calc import review_closure_events
from ryan_library.functions.tuflow.closure_durations_functions import summarise_results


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
