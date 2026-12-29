"""Synthetic tests for nested rainfall and explicit loss/adjustment conventions."""

import csv
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from ryan_library.functions.file_publication import staged_new_output
from ryan_library.functions.hydrology import nested_storm_tuflow as bundles
from ryan_library.functions.hydrology.nested_storms import (
    DepthAnchor,
    EventLosses,
    RainfallCurve,
    burst_losses_from_arr,
    curves_from_arr,
    generate_storm,
    write_tuflow_csv,
)
from ryan_library.functions.hydrology.rainfall_loss_screening import LossSpec


def _curve() -> RainfallCurve:
    return RainfallCurve("1%", "synthetic", (DepthAnchor(1, 4), DepthAnchor(2, 6), DepthAnchor(4, 8)))


@dataclass
class _Event:
    aep_name: str
    duration: float
    depth_point: float
    arf: float
    depth_areal: float
    cc_scenario: str | None = None
    initial_loss: float = 2
    continuing_loss: float = 3
    preburst: object | None = None


def test_arr_uses_scenario_point_depth_once_and_retains_identity() -> None:
    events = (_Event("1%", 1, 4, 0.5, 2, "2050_SSP2"), _Event("1%", 4, 8, 0.75, 6, "2050_SSP2"))
    (curve,) = curves_from_arr(events, source="site A")
    assert curve.scenario == "2050_SSP2"
    assert generate_storm(curve, 4).burst_total_mm == 6
    assert generate_storm(curve, 4, arf_override=1).burst_total_mm == 8
    assert burst_losses_from_arr(events[1]).spec.initial_loss_mm == 2
    with pytest.raises(ValueError, match="unique"):
        curves_from_arr((*events, events[0]), source="site A")
    with pytest.raises(ValueError, match="disagree"):
        curves_from_arr((_Event("1%", 1, 4, 0.5, 4),), source="site A")
    with pytest.raises(ValueError, match="explicit preburst"):
        burst_losses_from_arr(_Event("1%", 4, 8, 1, 8, preburst=object()))


def test_csv_gross_and_excess_are_explicit_and_no_clobber(tmp_path: Path) -> None:
    curve = _curve()
    storm = generate_storm(curve, 4, loading="FL", losses=EventLosses(LossSpec(4, continuing_loss_mm_per_hour=0)))
    short = generate_storm(curve, 2)
    path = tmp_path / "rain.csv"
    write_tuflow_csv(path, {"long": storm, "short": short}, kind="gross")
    with path.open(newline="", encoding="utf-8") as stream:
        rows = list(csv.reader(stream))
    assert rows[0] == ["Time", "long", "short"]
    assert [float(row[1]) for row in rows[1:]] == [0, 4, 2, 1, 1, 0]
    assert rows[-1][2] == ""
    assert float(rows[-1][0]) == pytest.approx(5 / 60)
    with pytest.raises(FileExistsError):
        write_tuflow_csv(path, {"long": storm}, kind="gross")
    with pytest.raises(ValueError, match="Missing"):
        write_tuflow_csv(tmp_path / "missing.csv", {"short": short}, kind="excess")
    ambiguous = tmp_path / "ambiguous.csv"
    with pytest.raises(ValueError, match="unique"):
        write_tuflow_csv(ambiguous, {"long": storm, " LONG ": storm}, kind="gross")
    assert not ambiguous.exists()
    write_tuflow_csv(tmp_path / "excess.csv", {"long": storm}, kind="excess")


@pytest.mark.parametrize("column_format", [True, False])
def test_bundle_failure_after_first_csv_is_private(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, column_format: bool
) -> None:
    storm = generate_storm(_curve(), 4, losses=EventLosses(LossSpec(0, continuing_loss_mm_per_hour=0)))
    destination = tmp_path / "inflows"
    real_write = write_tuflow_csv
    writes: list[Path] = []

    def interrupted(path: Path, *args: Any, **kwargs: Any) -> None:
        assert not destination.exists()
        if writes:
            assert writes[0].is_file()
            raise KeyboardInterrupt
        real_write(path, *args, **kwargs)
        writes.append(path)

    monkeypatch.setattr(bundles, "write_tuflow_csv", interrupted)
    if column_format:
        with pytest.raises(KeyboardInterrupt):
            bundles.write_column_bundle(destination, {"A": {"E": storm}, "B": {"E": storm}}, kind="gross")
    else:
        with pytest.raises(KeyboardInterrupt):
            bundles.write_tuflow_bundle(destination, {"A": storm, "B": storm}, boundary_name="RF", kind="gross")
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("directory", [True, False])
def test_competing_empty_directory_and_file_are_preserved(tmp_path: Path, directory: bool) -> None:
    destination = tmp_path / "output"

    def race() -> None:
        with staged_new_output(destination) as staged:
            if directory:
                staged.mkdir()
                (staged / "owned").touch()
                destination.mkdir()
            else:
                staged.write_text("new", encoding="utf-8")
                destination.write_text("existing", encoding="utf-8")

    with pytest.raises(OSError):
        race()
    if directory:
        assert destination.is_dir()
        assert not list(destination.iterdir())
    else:
        assert destination.read_text(encoding="utf-8") == "existing"
    assert not list(tmp_path.glob(".ryan-stage-*"))
