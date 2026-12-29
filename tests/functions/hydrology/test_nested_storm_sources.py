"""Offline saved-input adapter and event bundle tests."""

import csv
import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

from ryan_library.functions.hydrology.nested_storm_sources import (
    arr_preburst_ratio,
    constant_preburst_increments,
    curve_from_arr_file,
    curve_from_arr_response,
    curve_from_bom_file,
    read_arr_response,
    regional_storm_losses,
    selected_preburst_ratio,
)
from ryan_library.functions.hydrology.nested_storm_tuflow import write_tuflow_bundle
from ryan_library.functions.hydrology.nested_storms import EventLosses, generate_storm
from ryan_library.functions.hydrology.rainfall_loss_screening import LossSpec


class _Response:
    def ifd_table(self, year: int) -> dict[str, Any]:
        scale = 1 if year == 1990 else 2
        return {
            "index": [5, 60, 120],
            "columns": [1, 2],
            "data": [[5 * scale, 4], [20 * scale, 10], [30 * scale, 15]],
        }

    def layer(self, name: str, required: bool = False) -> dict[str, Any] | None:
        if name == "Preburst50":
            return {"index": [60], "columns": [1, 2], "data": [[0.1, 0.2]]}
        if required:
            msg = f"Missing {name}"
            raise ValueError(msg)
        return None

    def climate_change_rainfall_factors(self, baseline_year: int, ssp: str) -> tuple[list[float], list[float]]:
        assert (baseline_year, ssp) == (2050, "SSP2")
        return [1, 2], [1.2, 1.5]

    def climate_change_loss_factors(self, baseline_year: int, ssp: str) -> tuple[float, float]:
        assert (baseline_year, ssp) == (2050, "SSP2")
        return 0.8, 0.5


def test_tuflow_bundle(tmp_path: Path) -> None:
    curve = curve_from_arr_response(_Response(), "1%", source="site")
    first = generate_storm(curve, 60, timestep_min=5, losses=EventLosses(LossSpec(2, continuing_loss_mm_per_hour=3)))
    second = generate_storm(curve, 120, timestep_min=10, losses=EventLosses(LossSpec(5, continuing_loss_mm_per_hour=1)))
    storms = {"AEP1_60_FL": first, "AEP1_120_ML": second}
    folder = tmp_path / "gross"
    write_tuflow_bundle(folder, storms, boundary_name="RF", kind="gross")
    with (folder / "bc_dbase.csv").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.reader(stream))
    assert rows[1] == ["RF", r"rf_inflow\rain_~NSTORM~.csv", "Time", "Rainfall"]
    for name, storm in storms.items():
        assert f"BC Event Source == ~NSTORM~ | {name}" in (folder / "Event_File.tef").read_text(encoding="utf-8")
        with (folder / "rf_inflow" / f"rain_{name}.csv").open(encoding="utf-8", newline="") as stream:
            rain_rows = list(csv.reader(stream))
        assert sum(float(row[1]) for row in rain_rows[1:]) == pytest.approx(storm.burst_total_mm)
        assert float(rain_rows[-1][0]) == pytest.approx((storm.duration_min + storm.timestep_min) / 60)
    trd = (folder / "rainfall_losses.trd").read_text(encoding="utf-8")
    assert "Set Variable IL_RF == 2.0" in trd or "Set Variable IL_RF == 2\n" in trd
    assert "Set Variable IL_RF == 5.0" in trd or "Set Variable IL_RF == 5\n" in trd
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["native_qualified"] is False
    assert manifest["sha256"] == {
        path.relative_to(folder).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in folder.rglob("*")
        if path.is_file() and path.name != "manifest.json"
    }
    assert "evidence" not in manifest["events"]["AEP1_60_FL"]["curve"]
    with pytest.raises(FileExistsError):
        write_tuflow_bundle(folder, storms, boundary_name="RF", kind="gross")
    excess = tmp_path / "excess"
    write_tuflow_bundle(excess, storms, boundary_name="RF", kind="excess")
    assert "Set Variable IL_RF == 0.0" in (excess / "rainfall_losses.trd").read_text(encoding="utf-8")
    with pytest.raises(ValueError, match="Unsafe"):
        write_tuflow_bundle(tmp_path / "unsafe", {"../bad": first}, boundary_name="RF", kind="gross")
    assert not (tmp_path / "unsafe").exists()


def test_saved_response_uses_actual_pytuflow_reader(tmp_path: Path) -> None:
    pytest.importorskip("pytuflow.arr.api_client")
    path = tmp_path / "arr.json"
    path.write_text(
        json.dumps(
            {
                "layers": {
                    "RecIFD": {
                        "Default Current (2030) Baseline": {
                            "index": [5, 60],
                            "columns": [1],
                            "data": [[5], [20]],
                        }
                    },
                    "StormLossesNonNSW": {"Storm Initial Losses (mm)": 12, "Storm Continuing Losses (mm/h)": 3},
                    "Preburst50": {"index": [60], "columns": [1], "data": [[0.1]]},
                }
            }
        ),
        encoding="utf-8",
    )
    curve_no_echo = curve_from_arr_file(path, "1%", arf_override=1)
    assert curve_no_echo.evidence is not None
    assert curve_no_echo.evidence.sha256 == hashlib.sha256(path.read_bytes()).hexdigest()
    raw = json.loads(path.read_bytes())
    raw.update(datahub_version="synthetic", input_data={"Latitude": -30, "Longitude": 120})
    path.write_text(json.dumps(raw))
    saved = curve_from_arr_file(path, "1%", arf_override=1)
    selection = EventLosses(LossSpec(2, continuing_loss_mm_per_hour=3))
    exported = generate_storm(saved, 60, timestep_min=5, losses=selection)
    folder = tmp_path / "audited"
    write_tuflow_bundle(folder, {"rain": exported}, boundary_name="RF", kind="gross")
    evidence = json.loads((folder / "manifest.json").read_bytes())["events"]["rain"]["curve"]["evidence"]
    assert evidence["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
    assert evidence["latitude"] == "-30"
    assert evidence["longitude"] == "120"
    assert evidence["datahub_version"] == "synthetic"
    assert "RecIFD" in evidence["available_layers"]
    response = read_arr_response(path)
    curve = curve_from_arr_response(response, "1%", source=str(path), arf_override=1)
    spec, source = regional_storm_losses(response, "1%")
    ratio, layer = selected_preburst_ratio(response, "1%", 60, percentile="recommended")
    storm = generate_storm(
        curve,
        60,
        timestep_min=5,
        losses=EventLosses(spec, "storm_reduce", preburst_ratio=ratio, source=source, preburst_source=layer),
    )
    assert storm.burst_total_mm == pytest.approx(20)
    assert storm.applied_losses == LossSpec(10, continuing_loss_mm_per_hour=3)


# Minimal numerical extracts from the accepted PyTUFLOW source revision
# 0121101650fd8e931af8d09cadb23bd43f6fefbd, tests/arr/fixtures:
# api_response_1990.json (blob 95621ea57f915dc74a72d86ff0aa02f1309938e9)
# api_response_seq.json (blob 508653d3bb0b98c2ae70b8af98b894ff84b80ee0).
# One 1% AEP column through 60 min; no original full response is copied.
def _regional_reference(path: Path, *, nsw: bool) -> None:
    durations = [5, 10, 15, 20, 25, 30, 45, 60]
    if nsw:
        depths = [25.4, 41.3, 51.7, 59.2, 65.0, 69.6, 80.3, 88.3]
    else:
        depths = [25.8, 41.4, 51.9, 59.8, 66.1, 71.4, 84.0, 93.8]
    layer = "RecPreburst" if nsw else "Preburst50"
    layers: dict[str, Any] = {
        "RecIFD": {
            "Default Current (2030) Baseline": {
                "index": durations,
                "columns": [1],
                "data": [[value] for value in depths],
            },
        },
        layer: {"index": [60], "columns": [1], "data": [[0.455 if nsw else 0.103]]},
        "ARFParams": {
            "a": "0.327",
            "b": "0.241",
            "c": "0.448",
            "d": "0.36",
            "e": "0.00096",
            "f": "0.48",
            "g": "-0.21",
            "h": "0.012",
            "i": "-0.0013",
        },
    }
    if nsw:
        layers["NewStormLosses"] = {
            "losses": [{"AEP": "1%", "Storm Initial Loss (mm)": 20, "Continuing Loss (mm/h)": 1}],
        }
    else:
        layers["StormLossesNonNSW"] = {"Storm Initial Losses (mm)": 14, "Storm Continuing Losses (mm/h)": 2.1}
    path.write_text(json.dumps({"layers": layers}), encoding="utf-8")


def test_real_nsw_reference_requires_complete_storm(tmp_path: Path) -> None:
    pytest.importorskip("pytuflow.arr.api_client")
    pytest.importorskip("pytuflow.arr.arf")
    path = tmp_path / "nsw_reference.json"
    _regional_reference(path, nsw=True)
    response = read_arr_response(path)
    curve = curve_from_arr_response(response, "1%", source="NSW reference", area_km2=11.4)
    assert curve.anchors[-1].arf == pytest.approx(0.8901146437226994, rel=1e-12)
    assert curve.area_km2 == 11.4
    assert curve.ifd_baseline_year == 2030
    assert curve.source_arf_override is None
    spec, source = regional_storm_losses(response, "1%")
    ratio, layer = selected_preburst_ratio(response, "1%", 60, percentile="recommended")
    assert source == "ARR NewStormLosses (1%)"
    assert (ratio, layer) == (0.455, "RecPreburst")
    with pytest.raises(ValueError, match="exceeds"):
        generate_storm(curve, 60, timestep_min=5, losses=EventLosses(spec, "storm_reduce", preburst_ratio=ratio))
    prefix = constant_preburst_increments(curve, 60, timestep_min=5, preburst_duration_min=60, ratio=ratio)
    storm = generate_storm(
        curve, 60, timestep_min=5, losses=EventLosses(spec, "complete", preburst_increments_mm=prefix)
    )
    assert storm.preburst_mm == pytest.approx(40.1765)
    assert storm.burst_total_mm == pytest.approx(78.59712304071435)
    assert storm.applied_losses == LossSpec(20, continuing_loss_mm_per_hour=1)
    assert storm.excess_mm is not None
    assert sum(storm.excess_mm[:12]) > 0


def test_real_queensland_reference_regional_and_unity_arf(tmp_path: Path) -> None:
    pytest.importorskip("pytuflow.arr.api_client")
    pytest.importorskip("pytuflow.arr.arf")
    path = tmp_path / "seq_reference.json"
    _regional_reference(path, nsw=False)
    response = read_arr_response(path)
    curve = curve_from_arr_response(response, "1%", source="SEQ reference", area_km2=5)
    assert curve.anchors[-1].arf == pytest.approx(0.9374810668222707, rel=1e-12)
    spec, source = regional_storm_losses(response, "1%")
    ratio, layer = selected_preburst_ratio(response, "1%", 60, percentile="recommended")
    assert source == "ARR StormLossesNonNSW"
    assert (ratio, layer) == (0.103, "Preburst50")
    losses = EventLosses(spec, "storm_reduce", preburst_ratio=ratio)
    storm = generate_storm(curve, 60, timestep_min=5, losses=losses)
    unity = generate_storm(curve, 60, timestep_min=5, losses=losses, arf_override=1)
    assert storm.burst_total_mm == pytest.approx(87.93572406792899)
    assert unity.burst_total_mm == pytest.approx(93.8)
    assert storm.preburst_mm == pytest.approx(9.6614)
    assert storm.applied_losses is not None
    assert storm.applied_losses.initial_loss_mm == pytest.approx(4.3386)
    assert storm.applied_losses.continuing_loss_mm_per_hour == 2.1
    assert unity.applied_losses == storm.applied_losses


@pytest.mark.parametrize("intensity", [False, True])
def test_bom_csv_reader_round_trip_depth_and_intensity(tmp_path: Path, *, intensity: bool) -> None:
    path = tmp_path / "bom.csv"
    title = "All Design Rainfall Intensity (mm/h)" if intensity else "All Design Rainfall Depth (mm)"
    values = "5 min,5,120,144\n1 hour,60,30,36\n" if intensity else "5 min,5,10,12\n1 hour,60,30,36\n"
    path.write_text(f"{title}\nDuration,Duration in min,1% AEP,1 in 200\n{values}", encoding="utf-8")
    original = path.read_bytes()
    curve = curve_from_bom_file(path, "1 in 200", area_km2=5, arf_override=1)
    assert [anchor.point_depth_mm for anchor in curve.anchors] == [12, 36]
    assert curve.aep == "1 in 200"
    assert curve.area_km2 == 5
    assert curve.source_arf_override == 1
    assert generate_storm(curve, 60, timestep_min=5).burst_total_mm == pytest.approx(36)
    assert path.read_bytes() == original
    common = curve_from_bom_file(path, "1% AEP", arf_override=1)
    assert common.aep == "1% AEP"
    assert [anchor.point_depth_mm for anchor in common.anchors] == [10, 30]


def test_bom_label_uses_actual_arr_arf_and_preburst_lookup(tmp_path: Path) -> None:
    pytest.importorskip("pytuflow.arr.api_client")
    pytest.importorskip("pytuflow.arr.arf")
    response_path = tmp_path / "arr.json"
    _regional_reference(response_path, nsw=False)
    response = read_arr_response(response_path)
    bom_path = tmp_path / "bom.csv"
    bom_path.write_text(
        "All Design Rainfall Depth (mm)\nDuration,Duration in min,1% AEP\n5 min,5,25.8\n1 hour,60,93.8\n",
        encoding="utf-8",
    )
    curve = curve_from_bom_file(bom_path, "1% AEP", response=response, area_km2=5)
    assert curve.aep == "1% AEP"
    assert curve.anchors[-1].arf == pytest.approx(0.9374810668222707, rel=1e-12)
    assert generate_storm(curve, 60, timestep_min=5).burst_total_mm == pytest.approx(87.93572406792899)
    assert selected_preburst_ratio(response, curve.aep, 60, percentile="recommended") == (0.103, "Preburst50")
    assert regional_storm_losses(response, curve.aep)[0] == LossSpec(14, continuing_loss_mm_per_hour=2.1)


@pytest.mark.parametrize("label", ["0.5%", "0.5% AEP", "1 in 200", "1/200 AEP", "1:200"])
def test_exact_rare_aep_labels(label: str, tmp_path: Path) -> None:
    pytest.importorskip("pytuflow.arr.api_client")
    path = tmp_path / "rare.json"
    path.write_text(
        json.dumps({"layers": {"Preburst50": {"index": [60], "columns": [0.5], "data": [[0.2]]}}}),
        encoding="utf-8",
    )
    response = read_arr_response(path)
    assert arr_preburst_ratio(response, label, 60, percentile="50%") == 0.2
