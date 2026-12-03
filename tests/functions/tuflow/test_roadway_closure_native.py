"""Native TUFLOW Module 09 replay on the existing pinned test-data submodule."""

import csv
from pathlib import Path

import pytest

from ryan_library.functions.hydrology.closure_intervals import ClosureResult, sampled_exceedance_hours
from ryan_library.functions.hydrology.roadway_closure import TrafficabilityPolicy, assess_trafficability
from ryan_library.functions.tuflow.closure_durations_functions import calculate_threshold_durations
from ryan_library.functions.tuflow.roadway_closure_po import iter_po_closure_events
from ryan_library.processors.tuflow.base_processor import BaseProcessor

ROOT = Path(__file__).parents[2] / "test_data" / "tuflow" / "tutorials" / "Module_09" / "results"


# Independently computed from the original CSV tokens at test-data b7fca698.
# Each case exercises a real 3-hour simulation, not a complete TP ensemble.
@pytest.mark.parametrize(
    ("stem", "sampled_50", "linear_50", "periods_50", "linear_1"),
    [
        ("01p_1hr", 0.633346, 0.6361423275449206, 1, 2.416038924230554),
        ("01p_2hr", 0.816683, 0.8188927404903472, 1, 2.315991902089972),
        ("02p_1hr", 0.500010, 0.511183582740752, 1, 2.393803440598786),
        ("02p_2hr", 0.683347, 0.6758992407377385, 1, 2.2830974352756623),
        ("05p_1hr", 0.150003, 0.14123356092140393, 1, 2.3620724720462545),
        ("05p_2hr", 0.316673, 0.3097574619321163, 2, 2.249686546199905),
    ],
)
def test_native_module09_closure_replay(
    stem: str, sampled_50: float, linear_50: float, periods_50: int, linear_1: float
) -> None:
    path = ROOT / f"M09_5m_{stem}_001_PO.csv"
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream)
        assert next(reader)[2] == "Flow"
        assert next(reader)[2] == "Loc1_L"
        raw = [(float(row[1]), float(row[2])) for row in reader if row]
    processor = BaseProcessor.from_file(path)
    processor.process()
    assert processor.processed
    assert processor.input_health == "OK"
    events = list(iter_po_closure_events(processor.df, measurement_type="Flow", field="discharge"))
    assert len(events) == 1
    series = events[0].series
    assert series is not None
    assert series.discharge is not None
    assert series.identity.location == "Loc1_L"
    assert series.identity.source == str(path.absolute())
    assert series.identity.source_directory == str(path.parent.absolute())
    assert len(series.times_hours) == len(raw) == 181
    assert series.times_hours == pytest.approx([time for time, _ in raw], rel=0, abs=1e-12)
    assert series.discharge == pytest.approx([value for _, value in raw], rel=0, abs=1e-12)

    thresholds = [1.0, 50.0, 100.0]
    legacy = calculate_threshold_durations(processor.df, thresholds, "Flow")
    assert legacy["Event_Status"].eq("OK").all()
    timestep = raw[1][0] - raw[0][0]
    sampled = dict(zip(legacy["ThresholdFlow"].tolist(), legacy["Duration_Exceeding"].tolist(), strict=True))
    for threshold in thresholds:
        expected = sum(value > threshold for _, value in raw) * timestep
        assert sampled[threshold] == pytest.approx(expected, rel=0, abs=1e-12)
        assert sampled_exceedance_hours(series.discharge, threshold, timestep) == pytest.approx(
            expected, rel=0, abs=1e-12
        )
    assert sampled[50.0] == pytest.approx(sampled_50, rel=0, abs=1e-12)

    def assess(threshold: float) -> ClosureResult:
        # Time tokens are rounded to six decimal places; a 0.017 h support
        # bound admits the printed minute steps but rejects omitted minutes.
        return assess_trafficability(
            series,
            TrafficabilityPolicy("discharge", threshold, "Test criterion only"),
            max_gap_hours=0.017,
        ).result

    truncated = assess(1.0)
    assert truncated.censored
    assert truncated.final_reopening_hours is None
    assert truncated.total_hours == pytest.approx(linear_1, rel=0, abs=1e-12)
    closed = assess(50.0)
    assert not closed.censored
    assert closed.total_hours == pytest.approx(linear_50, rel=0, abs=1e-12)
    assert closed.closure_count == periods_50
    if periods_50 == 2:
        assert closed.longest_hours == pytest.approx(0.1689267905326357, rel=0, abs=1e-12)
    dry = assess(100.0)
    assert dry.closure_count == 0
    assert dry.total_hours == 0
    assert not dry.censored
