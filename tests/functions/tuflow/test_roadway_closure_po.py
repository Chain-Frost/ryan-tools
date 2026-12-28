"""PO grouping and legacy sample-count parity."""

from pathlib import Path

import pandas as pd
import pytest

from ryan_library.functions.hydrology.closure_intervals import sampled_exceedance_hours
from ryan_library.functions.hydrology.roadway_closure import TrafficabilityPolicy, assess_trafficability
from ryan_library.functions.tuflow.closure_durations_functions import calculate_threshold_durations, summarise_results
from ryan_library.functions.tuflow.roadway_closure_po import iter_po_closure_events
from ryan_library.processors.tuflow.base_processor import BaseProcessor


def test_po_grouping_and_legacy_parity() -> None:
    frames: list[pd.DataFrame] = []
    for scenario in ("Existing", "Proposed"):
        for tp, values in (("TP01", [0, 0, 0]), ("TP02", [0, 10, 0]), ("TP03", [10, 10, 10])):
            frames.append(
                pd.DataFrame(
                    {
                        "directory_path": "output",
                        "trim_runcode": scenario,
                        "Location": "Road",
                        "aep_text": "01p",
                        "duration_text": "0060m",
                        "tp_text": tp,
                        "Type": "Flow",
                        "Time": [0, 1, 2],
                        "Value": values,
                    }
                )
            )
    frame = pd.concat(frames, ignore_index=True)
    legacy = calculate_threshold_durations(frame, [5.0], "Flow")
    assert summarise_results(legacy)["Central_Value"].tolist() == [1, 1]
    observed = list(iter_po_closure_events(frame, measurement_type="Flow", field="discharge", source_complete=True))
    assert len(observed) == 6
    for event in observed:
        assert event.series is not None
        assert event.series.discharge is not None
        expected = legacy.loc[
            legacy["trim_runcode"].eq(event.identity.scenario) & legacy["TP"].eq(event.identity.tp),
            "Duration_Exceeding",
        ].iloc[0]
        assert sampled_exceedance_hours(event.series.discharge, 5, 1) == expected
        result = assess_trafficability(event.series, TrafficabilityPolicy("discharge", 5, "rule"), max_gap_hours=1)
        assert result.result.total_hours == {"TP01": 0, "TP02": 1, "TP03": 2}[event.identity.tp]


@pytest.mark.parametrize("value", [-99999.0, float("nan"), float("inf")])
def test_po_invalid_event_is_not_dry(value: float) -> None:
    frame = pd.DataFrame({"Location": ["Road", "Road"], "Type": ["Flow", "Flow"], "Time": [0, 1], "Value": [0, value]})
    event = next(iter_po_closure_events(frame, measurement_type="Flow", field="discharge", source_complete=True))
    assert event.series is None
    assert event.error is not None


@pytest.mark.parametrize("paths", [["a.csv", "b.csv"], ["a.csv", None]])
def test_po_ambiguous_source_is_unusable(paths: list[str | None]) -> None:
    frame = pd.DataFrame(
        {"Location": ["Road", "Road"], "Type": ["Flow", "Flow"], "Time": [0, 1], "Value": [0, 2], "path": paths}
    )
    event = next(iter_po_closure_events(frame, measurement_type="Flow", field="discharge", source_complete=True))
    assert event.series is None
    assert event.error == "PO group contains missing or multiple source paths"


def test_bare_frame_requires_source_completeness_evidence() -> None:
    frame = pd.DataFrame({"Location": ["Road"], "Type": ["Flow"], "Time": [0], "Value": [0]})
    with pytest.raises(ValueError, match="verified complete"):
        list(iter_po_closure_events(frame, measurement_type="Flow", field="discharge"))


@pytest.mark.parametrize("rejected_index", [0, 1, 2])
def test_processor_rejections_do_not_become_dry_events(tmp_path: Path, rejected_index: int) -> None:
    path = tmp_path / "Existing_01p_0060m_TP01_PO.csv"
    values = ["0", "0", "0"]
    values[rejected_index] = "**********"
    path.write_text(
        "Descriptor,Time,Flow\nLocation,Time,Road\n"
        + "".join(f"row,{hour},{value}\n" for hour, value in enumerate(values)),
        encoding="utf-8",
    )
    processor = BaseProcessor.from_file(path)
    processor.process()
    assert processor.input_health == "PARTIAL"
    assert processor.rejected_samples == 1
    assert len(processor.df) == 2
    original = processor.df.copy()
    # Even an explicit bare-frame assertion cannot override processor evidence.
    events = list(iter_po_closure_events(processor, measurement_type="Flow", field="discharge", source_complete=True))
    assert len(events) == 1
    assert events[0].series is None
    assert events[0].error == "Unusable PO source: PARTIAL; rejected samples=1"
    assert events[0].identity.source == str(path.absolute())
    pd.testing.assert_frame_equal(processor.df, original)
    assert processor.rejected_samples == 1


def test_wholly_rejected_processor_is_not_an_empty_success(tmp_path: Path) -> None:
    path = tmp_path / "Existing_01p_0060m_TP01_PO.csv"
    path.write_text("Descriptor,Time,Flow\nLocation,Time,Road\nrow,0,**********\n", encoding="utf-8")
    processor = BaseProcessor.from_file(path)
    processor.process()
    assert processor.df.empty
    events = list(iter_po_closure_events(processor, measurement_type="Flow", field="discharge"))
    assert len(events) == 1
    assert events[0].series is None
    assert events[0].error is not None
