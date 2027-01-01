"""Independent arithmetic controls for the synthetic IFD-to-TUFLOW exchange.

The inputs come from examples/engineering/synthetic_ifd.csv. Source intensity,
event labels and output units follow docs/WORKFLOW_EXAMPLES.md under "Exchange
engineering data between packages". The nested generation and fractional
continuing-loss conventions come from the public Ryan Hydrology docstrings
for generate_storm and rainfall_excess_increments. The examples choose both
the loading order and loss inputs. The readback exercises PyTUFLOW's parser.
Native rainfall timing and loss accounting, model hydraulics, and the
applicability of the selected inputs to a real catchment require separate evidence.
"""

import csv
import json
from fractions import Fraction
from hashlib import sha256
from math import fsum
from pathlib import Path

import pytest
from ryan_hydrology.functions.hydrology.nested_storm_sources import curve_from_bom_file
from ryan_hydrology.functions.hydrology.nested_storm_tuflow import write_tuflow_bundle
from ryan_hydrology.functions.hydrology.nested_storms import EventLosses, generate_storm
from ryan_hydrology.functions.hydrology.rainfall_loss_screening import LossSpec

from examples.engineering.ifd_to_tuflow_storm import EVENT, SOURCE, export_storm, read_rainfall


def _point_depths(aep: str) -> dict[int, Fraction]:
    with SOURCE.open(encoding="utf-8", newline="") as source:
        assert next(source).strip() == "All Design Rainfall Intensity (mm/h)"
        return {
            int(row["Duration in min"]): Fraction(row[aep]) * int(row["Duration in min"]) / 60
            for row in csv.DictReader(source)
        }


def test_example_gross_rainfall_from_source_intensity(tmp_path: Path) -> None:
    pytest.importorskip("pytuflow")
    duration_depth = _point_depths("1% AEP")
    # At 45 minutes the cumulative depth is the midpoint of the 30- and 60-minute anchors.
    depth_at_45 = (duration_depth[30] + duration_depth[60]) / 2
    expected = (
        0,
        duration_depth[15],
        duration_depth[30] - duration_depth[15],
        depth_at_45 - duration_depth[30],
        duration_depth[60] - depth_at_45,
        0,
    )

    control = export_storm(SOURCE, tmp_path / "example")
    hours, increments = read_rainfall(control)
    assert hours == (0, 0.25, 0.5, 0.75, 1, 1.25)
    assert increments == tuple(float(depth) for depth in expected) == (0, 12, 6, 3, 3, 0)
    burst = increments[1:-1]
    for minutes, target in duration_depth.items():
        width = minutes // 15
        assert max(fsum(burst[start : start + width]) for start in range(len(burst) - width + 1)) == target
    # One mm over 1 km² represents 1,000 m³.
    assert fsum(increments) * 1_000 == duration_depth[60] * 1_000 == 24_000

    manifest = json.loads((control.parent / "manifest.json").read_text(encoding="utf-8"))
    summary = manifest["events"][EVENT]
    assert manifest["rainfall_kind"] == "gross"
    assert summary["curve"]["source_sha256"] == sha256(SOURCE.read_bytes()).hexdigest()
    assert summary["curve"]["aep"] == "1% AEP"
    assert summary["curve"]["original_unit"] == "mm/h"
    assert summary["gross_total_mm"] == pytest.approx(24)

    provenance = manifest["rainfall_provenance"]
    csv_name = f"rf_inflow/rain_{EVENT}.csv"
    file_record = provenance["files"][csv_name]
    assert provenance["units"] == {"time": "h", "rainfall": "mm/interval", "anchor_depth": "mm"}
    assert file_record["sha256"] == sha256((control.parent / csv_name).read_bytes()).hexdigest()
    column = file_record["columns"]["Rainfall"]
    assert column["event"] == EVENT
    event = provenance["events"][column["evidence"]]
    curve = provenance["curves"][event["curve"]]
    assert (event["aep"], curve["area_km2"], curve["original_unit"]) == ("1% AEP", 1, "mm/h")
    assert event["arf"] == {"target_factor": 1, "applied": False}
    assert event["temporal_pattern"] == {"method": "nested_frequency", "loading": "FL"}
    assert event["preburst_intervals"] == 0
    assert event["rainfall_kind"] == "gross"
    assert event["losses_applied"] is False
    assert manifest["native_qualified"] is False


def test_off_anchor_back_loaded_storm_closes_gross_and_excess_volume(tmp_path: Path) -> None:
    pytuflow = pytest.importorskip("pytuflow")
    aep, event = "2% AEP", "AEP2_60_BL"
    area_km2, arf = Fraction("2.4"), Fraction(3, 4)
    adjusted = {minutes: point * arf for minutes, point in _point_depths(aep).items()}
    # At 20 min one third of the 15-30 min segment has elapsed. At 40 min
    # one third of the 30-60 min segment has elapsed. Reverse the resulting
    # duration increments for back loading, then prepend the supplied preburst.
    depth_at_20 = (2 * adjusted[15] + adjusted[30]) / 3
    depth_at_40 = (2 * adjusted[30] + adjusted[60]) / 3
    preburst = 2
    gross = (Fraction(preburst), adjusted[60] - depth_at_40, depth_at_40 - depth_at_20, depth_at_20)

    il_mm = 3
    cl_mm_per_hour = 3
    cl_per_step = Fraction(cl_mm_per_hour, 3)  # 20 minutes is one third of an hour.
    # Preburst uses 2 mm of IL. The remaining 1 mm takes 2/5 of the first
    # 2.5 mm burst step, so CL applies during the remaining 3/5 of that step.
    crossing_cl = cl_per_step * (1 - (il_mm - preburst) / gross[1])
    excess = (Fraction(0), gross[1] - (il_mm - preburst) - crossing_cl, gross[2] - cl_per_step, gross[3] - cl_per_step)
    assert excess == (0, Fraction(9, 10), Fraction(11, 4), Fraction(31, 4))
    assert sum(gross) == sum(excess) + il_mm + crossing_cl + 2 * cl_per_step

    curve = curve_from_bom_file(SOURCE, aep, area_km2=float(area_km2), arf_override=float(arf))
    losses = EventLosses(
        LossSpec(il_mm, continuing_loss_mm_per_hour=cl_mm_per_hour, continuing_loss_timing="fractional"),
        "complete",
        preburst_increments_mm=(preburst,),
    )
    storm = generate_storm(curve, 60, timestep_min=20, loading="BL", losses=losses)

    # 60 min burst + 20 min preburst, with a leading and trailing zero.
    expected_hours = tuple(step / 3 for step in range(6))
    recorded_volumes: dict[str, float] = {}
    for kind in ("gross", "excess"):
        expected = gross if kind == "gross" else excess
        folder = tmp_path / kind
        write_tuflow_bundle(folder, {event: storm}, boundary_name="RF", kind=kind)
        control = folder / "synthetic.tcf"
        control.write_text("Event File == Event_File.tef\nBC Database == bc_dbase.csv\n", encoding="utf-8")
        frame = pytuflow.TCF(control).context({"e1": event}).bc_dbase().value("RF")
        hours = tuple(float(hour) for hour in frame.index)
        increments = tuple(float(depth) for depth in frame["Rainfall"])
        assert hours == pytest.approx(expected_hours, rel=0, abs=1e-12)
        assert increments == pytest.approx((0, *(float(depth) for depth in expected), 0), rel=0, abs=1e-12)
        assert increments[0] == increments[-1] == 0
        recorded_volumes[kind] = fsum(increments) * float(area_km2) * 1_000

        manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
        record = manifest["events"][event]
        assert manifest["rainfall_kind"] == kind
        assert record["curve"]["aep"] == aep
        assert record["curve"]["area_km2"] == float(area_km2)
        assert record["curve"]["source_arf_override"] == float(arf)
        assert record["preburst_mm"] == preburst
        assert record["preburst_intervals"] == 1
        assert record["gross_burst_mm"] == pytest.approx(float(adjusted[60]), rel=0, abs=1e-12)
        assert (record["model_il_mm"], record["model_cl_mm_per_hour"]) == (
            (il_mm, cl_mm_per_hour) if kind == "gross" else (0, 0)
        )

    # 2.4 km² converts 1 mm to 2,400 m³. A 1e-8 m³ absolute tolerance
    # accommodates float conversion and CSV parsing, with no relative tolerance.
    assert recorded_volumes["gross"] == pytest.approx(40_800, rel=0, abs=1e-8)
    assert recorded_volumes["excess"] == pytest.approx(27_360, rel=0, abs=1e-8)
    loss_volume = (il_mm + crossing_cl + 2 * cl_per_step) * area_km2 * 1_000
    assert recorded_volumes["gross"] - recorded_volumes["excess"] == pytest.approx(float(loss_volume), rel=0, abs=1e-8)
