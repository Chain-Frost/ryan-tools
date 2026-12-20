"""Trafficability and CSV adapter tests."""

from pathlib import Path

import pytest

from ryan_library.functions.hydrology.closure_adapters import read_hydraulic_csv
from ryan_library.functions.hydrology.roadway_closure import (
    EventIdentity,
    HydraulicSeries,
    TrafficabilityPolicy,
    assess_explicit_state,
    assess_trafficability,
)


@pytest.mark.parametrize(
    ("policy", "expected"),
    [
        (TrafficabilityPolicy("discharge", 5, "signed"), 0),
        (TrafficabilityPolicy("discharge", 5, "magnitude", magnitude=True), 1),
        (TrafficabilityPolicy("depth", 0.5, "depth"), 1),
        (TrafficabilityPolicy("velocity", 1, "velocity", magnitude=True), 1),
        (TrafficabilityPolicy("depth_velocity", 1, "product", magnitude=True), 1),
    ],
)
def test_policies(policy: TrafficabilityPolicy, expected: float) -> None:
    series = HydraulicSeries(
        EventIdentity("fixture", "Road"), (0, 1, 2), discharge=(0, -10, 0), depth=(0, 1, 0), velocity=(0, -2, 0)
    )
    result = assess_trafficability(series, policy, max_gap_hours=1)
    assert result.result.total_hours == expected


def test_explicit_and_missing_field() -> None:
    series = HydraulicSeries(EventIdentity("fixture", "Road"), (0, 1, 2), discharge=(0, 1, 0))
    result = assess_explicit_state(series, (False, True, False), policy_description="compound rule", max_gap_hours=1)
    assert result.result.total_hours == 1
    assert result.result.method == "previous"
    with pytest.raises(ValueError):
        assess_trafficability(series, TrafficabilityPolicy("depth", 1, "depth"), max_gap_hours=1)


def test_csv_units_and_source(tmp_path: Path) -> None:
    path = tmp_path / "observations.csv"
    path.write_text("minutes,Q,H,V\n0,0,0,0\n60,10,1,2\n120,0,0,0\n", encoding="utf-8")
    series = read_hydraulic_csv(
        path,
        EventIdentity("", "Road", "Existing", "01p", "0060m", "TP01"),
        time_column="minutes",
        time_to_hours=1 / 60,
        columns={"discharge": "Q", "depth": "H", "velocity": "V"},
    )
    assert series.times_hours == (0, 1, 2)
    assert series.identity.source == str(path.absolute())
    assert series.identity.source_directory == str(path.parent.absolute())
    assert series.identity.tp == "TP01"
    result = assess_trafficability(series, TrafficabilityPolicy("discharge", 5, "Q rule"), max_gap_hours=1)
    assert result.result.total_hours == 1


@pytest.mark.parametrize("data", ["0,1\n1,\n", "0,1\n1,-99999\n", "0,1\n0,2\n", "0,1\n2,inf\n", "0,1\n\n2,3\n"])
def test_invalid_csv(tmp_path: Path, data: str) -> None:
    path = tmp_path / "invalid.csv"
    path.write_text("t,Q\n" + data, encoding="utf-8")
    with pytest.raises(ValueError):
        read_hydraulic_csv(
            path,
            EventIdentity("", "Road"),
            time_column="t",
            time_to_hours=1,
            columns={"discharge": "Q"},
            no_data_values=(-99999.0,),
        )
