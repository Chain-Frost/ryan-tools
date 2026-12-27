"""Trafficability and CSV adapter tests."""

from pathlib import Path

import pytest

from ryan_library.functions.hydrology.closure_adapters import ClosureSite, assess_closure_table, read_hydraulic_csv
from ryan_library.functions.hydrology.closure_reporting import closure_records
from ryan_library.functions.hydrology.roadway_closure import (
    EventIdentity,
    HydraulicSeries,
    InputUnit,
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


@pytest.mark.parametrize("delimiter", [",", "\t"])
def test_shared_clock_site_rules(tmp_path: Path, delimiter: str) -> None:
    path = tmp_path / "roads.txt"
    path.write_text(
        "min,Q,H,V,unused\n0,0,0,0,x\n30,-10,1,-2,x\n60,0,0,0,x\n".replace(",", delimiter), encoding="utf-8-sig"
    )
    sites = {
        "East": ClosureSite({"discharge": "Q"}, TrafficabilityPolicy("discharge", 5, "East flow", magnitude=True)),
        "West": ClosureSite(
            {"depth": "H", "velocity": "V"}, TrafficabilityPolicy("depth_velocity", 0.5, "West product", magnitude=True)
        ),
    }
    results = assess_closure_table(
        path,
        sites,
        time_column="min",
        time_to_hours=1 / 60,
        max_gap_hours=0.5,
        delimiter=delimiter,
        scenario="Design",
        aep="01p",
        duration="0060m",
        tp="TP01",
    )
    assert results["East"].result.total_hours == 0.5
    west = results["West"]
    assert west.result.total_hours == 0.75
    assert west.identity == EventIdentity(str(path.absolute()), "West", "Design", "01p", "0060m", "TP01", str(tmp_path))
    assert west.policy_description == "West product"
    assert west.units == "m²/s"


@pytest.mark.parametrize(
    ("other", "data", "error"),
    [
        ("A", "1,0,1", "distinct across sites"),
        ("B", "1,0,-999", "line 3"),
        ("B", "1,0,-1", "West.*negative"),
        ("B", "2,0,1", "gap"),
        ("missing", "1,0,1", "missing"),
    ],
)
def test_site_failure_blocks_whole_table(tmp_path: Path, other: str, data: str, error: str) -> None:
    path = tmp_path / "roads.csv"
    path.write_text(f"time,A,B\n0,0,0\n{data}\n", encoding="utf-8")
    sites = {
        "East": ClosureSite({"discharge": "A"}, TrafficabilityPolicy("discharge", 2, "signed")),
        "West": ClosureSite({"depth": other}, TrafficabilityPolicy("depth", 0.5, "depth")),
    }
    with pytest.raises(ValueError, match=error):
        assess_closure_table(
            path,
            sites,
            time_column="time",
            time_to_hours=1,
            max_gap_hours=1,
            delimiter=",",
            no_data_values=(-999,),
        )


def test_declared_units_equivalent_and_provenance(tmp_path: Path) -> None:
    path = tmp_path / "declared.csv"
    path.write_text("t,Q,H,V\n0,0,0,0\n3600,10000,100,7.2\n7200,0,0,0\n", encoding="utf-8")
    series = read_hydraulic_csv(
        path,
        EventIdentity("", "Road"),
        time_column="t",
        time_unit="second",
        columns={"discharge": "Q", "depth": "H", "velocity": "V"},
        column_units={"Q": "L/s", "H": "cm", "V": "km/h"},
    )
    assert series.times_hours == (0, 1, 2)
    assert series.discharge == (0, 10, 0)
    assert series.depth == (0, 1, 0)
    assert series.velocity == (0, 2, 0)
    assert series.input_units == (
        InputUnit("t", "second", "h", 1 / 3600),
        InputUnit("Q", "L/s", "m³/s", 0.001),
        InputUnit("H", "cm", "m", 0.01),
        InputUnit("V", "km/h", "m/s", 5 / 18),
    )
    result = assess_trafficability(series, TrafficabilityPolicy("depth_velocity", 1, "test"), max_gap_hours=1)
    assert result.result.total_hours == 1
    assert result.input_units == series.input_units
    assert closure_records(result)["input_units"] == [
        {
            "column": item.column,
            "source_unit": item.source_unit,
            "effective_unit": item.effective_unit,
            "factor": item.factor,
        }
        for item in series.input_units
    ]


def test_declared_units_shared_clock(tmp_path: Path) -> None:
    path = tmp_path / "roads.csv"
    path.write_text("t,Q,H,V\n0,0,0,0\n30,-10,100,-2\n60,0,0,0\n", encoding="utf-8")
    sites = {
        "East": ClosureSite({"discharge": "Q"}, TrafficabilityPolicy("discharge", 5, "test", magnitude=True)),
        "West": ClosureSite(
            {"depth": "H", "velocity": "V"},
            TrafficabilityPolicy("depth_velocity", 0.5, "test", magnitude=True),
        ),
    }
    result = assess_closure_table(
        path,
        sites,
        time_column="t",
        time_unit="min",
        column_units={"Q": "m3/s", "H": "cm", "V": "m/s"},
        max_gap_hours=0.5,
        delimiter=",",
    )
    assert result["East"].result.total_hours == 0.5
    assert result["West"].result.total_hours == 0.75
    assert [item.column for item in result["East"].input_units] == ["t", "Q"]
    assert [item.column for item in result["West"].input_units] == ["t", "H", "V"]


@pytest.mark.parametrize(
    ("time_unit", "factor", "column_units", "error"),
    [
        (None, None, None, "exactly one"),
        ("h", 1, None, "exactly one"),
        ("m", None, None, "Incompatible units"),
        ("h", None, {"Q": "m/s"}, "Incompatible units"),
        ("h", None, {"Q": "unknown"}, "Unknown unit"),
        ("h", None, {}, "exactly the selected"),
        ("h", None, {"Q": "m³/s", "unused": "m"}, "exactly the selected"),
    ],
)
def test_invalid_declarations(
    tmp_path: Path,
    time_unit: str | None,
    factor: float | None,
    column_units: dict[str, str] | None,
    error: str,
) -> None:
    path = tmp_path / "declared.csv"
    path.write_text("t,Q\n0,0\n1,1\n", encoding="utf-8")
    with pytest.raises(ValueError, match=error):
        read_hydraulic_csv(
            path,
            EventIdentity("", "Road"),
            time_column="t",
            time_unit=time_unit,
            time_to_hours=factor,
            columns={"discharge": "Q"},
            column_units=column_units,
        )


def test_canonical_metadata_without_numeric_conversion(tmp_path: Path) -> None:
    path = tmp_path / "canonical.csv"
    path.write_text("t,Q\n0,0\n1,10\n2,0\n", encoding="utf-8")
    series = read_hydraulic_csv(
        path,
        EventIdentity("", "Road"),
        time_column="t",
        time_unit="hr",
        columns={"discharge": "Q"},
        column_units={"Q": "m3/s"},
    )
    legacy = read_hydraulic_csv(
        path,
        EventIdentity("", "Road"),
        time_column="t",
        time_to_hours=1,
        columns={"discharge": "Q"},
    )
    assert series.discharge == legacy.discharge
    assert series.times_hours == legacy.times_hours
    assert series.input_units == (InputUnit("t", "hr", "h", 1), InputUnit("Q", "m3/s", "m³/s", 1))
    assert not legacy.input_units
    assert "input_units" not in closure_records(
        assess_trafficability(legacy, TrafficabilityPolicy("discharge", 5, "test"), max_gap_hours=1)
    )


def test_declared_units_no_data_is_source_value(tmp_path: Path) -> None:
    path = tmp_path / "declared.csv"
    path.write_text("t,H\n0,0\n1,999\n", encoding="utf-8")
    with pytest.raises(ValueError, match="no-data"):
        read_hydraulic_csv(
            path,
            EventIdentity("", "Road"),
            time_column="t",
            time_unit="h",
            columns={"depth": "H"},
            column_units={"H": "cm"},
            no_data_values=(999,),
        )
