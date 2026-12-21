"""Candidate TUFLOW inputs for a single boundary and composite nested event axis."""

from __future__ import annotations

import csv
import json
import re
from collections.abc import Mapping
from dataclasses import asdict
from math import fsum, isfinite
from pathlib import Path
from typing import Literal

from ..file_publication import staged_new_output
from ..file_verification import hash_file, is_junction
from .nested_storms import StormResult, write_tuflow_csv

RainKind = Literal["gross", "excess"]
_TOKEN = re.compile(r"[A-Za-z0-9_]{1,100}")


_CONTROL_FILES = {"bc_dbase.csv", "Event_File.tef", "rainfall_losses.trd"}


def column_bundle_files(boundaries: Mapping[str, Mapping[str, StormResult]]) -> set[str]:
    """Return the exact relative filenames planned for a column bundle."""
    return _CONTROL_FILES | {f"{name}.csv" for name in boundaries}


def check_storm_files(folder: Path, expected: set[str]) -> None:
    """Reject missing, empty, linked or unexpected outputs before publishing a storm run."""
    actual: set[str] = set()
    for path in folder.rglob("*"):
        if path.is_symlink() or is_junction(path) or (not path.is_dir() and not path.is_file()):
            msg = f"Unexpected storm output type: {path}"
            raise OSError(msg)
        if path.is_file():
            if not path.stat().st_size:
                msg = f"Empty storm output: {path}"
                raise OSError(msg)
            actual.add(path.relative_to(folder).as_posix())
    if actual != expected:
        msg = f"Incomplete storm inventory: missing {sorted(expected - actual)}, unexpected {sorted(actual - expected)}"
        raise OSError(msg)


def _loss_values(storm: StormResult, kind: RainKind) -> tuple[float, float]:
    if storm.applied_losses is None or storm.loss_selection is None:
        msg = "Bundle requires explicit losses (zero is allowed)"
        raise ValueError(msg)
    if kind == "excess":
        if storm.excess_mm is None:
            msg = "Excess bundle requires calculated rainfall excess"
            raise ValueError(msg)
        return 0.0, 0.0
    cl = storm.applied_losses.continuing_loss_mm_per_hour
    if cl is None or storm.loss_selection.proportional_loss_fraction != 0:
        msg = "Gross IL/CL bundle cannot encode proportional or coefficient loss; use explicit excess instead"
        raise ValueError(msg)
    return storm.applied_losses.initial_loss_mm, cl


def _validate_bundle(storms: Mapping[str, StormResult], boundary_name: str, kind: RainKind) -> None:
    if kind not in ("gross", "excess") or not storms or _TOKEN.fullmatch(boundary_name) is None:
        msg = "Select gross/excess and nonempty events; boundary requires a safe ASCII token"
        raise ValueError(msg)
    if len({name.casefold() for name in storms}) != len(storms):
        msg = "Event tokens must be case-insensitively unique"
        raise ValueError(msg)
    if len({storm.curve.source for storm in storms.values()}) != 1:
        msg = "Bundle represents one site/source and one rainfall boundary"
        raise ValueError(msg)
    for name, storm in storms.items():
        if _TOKEN.fullmatch(name) is None:
            msg = f"Unsafe TUFLOW event token: {name!r}"
            raise ValueError(msg)
        values = storm.gross_mm if kind == "gross" else storm.excess_mm
        if not values or any(not isfinite(value) or value < 0 for value in values):
            msg = f"Missing or invalid rainfall series: {name}"
            raise ValueError(msg)
        _loss_values(storm, kind)


def _write_controls(folder: Path, storms: Mapping[str, StormResult], boundary_name: str, kind: RainKind) -> None:
    with (folder / "bc_dbase.csv").open("x", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["Name", "Source", "Column 1", "Column 2"])
        writer.writerow([boundary_name, r"rf_inflow\rain_~NSTORM~.csv", "Time", "Rainfall"])
    with (folder / "Event_File.tef").open("x", encoding="utf-8") as stream:
        for name in storms:
            stream.write(f"Define Event == {name}\n    BC Event Source == ~NSTORM~ | {name}\nEnd Define\n\n")
    with (folder / "rainfall_losses.trd").open("x", encoding="utf-8") as stream:
        stream.write("! Candidate loss variables only; explicitly connect to the intended model loss mechanism.\n")
        if kind == "excess":
            stream.write("! Already excess rainfall: disable duplicate rainfall loss and review soil infiltration.\n")
            stream.write("! Excess is spread over each CSV interval, including the interval where IL is exhausted.\n")
        else:
            stream.write("! Global Rainfall can start excess within the interval where IL is exhausted.\n")
            stream.write("! The model determines CL timing; the Python crossing-bin option is not exported.\n")
        for index, (name, storm) in enumerate(storms.items()):
            initial, continuing = _loss_values(storm, kind)
            condition = "If" if index == 0 else "Else If"
            stream.write(f"{condition} Event == {name}\n")
            stream.write(f"    Set Variable IL_{boundary_name} == {initial}\n")
            stream.write(f"    Set Variable CL_{boundary_name} == {continuing}\n")
        stream.write("Else\n    Pause == Nested Storm Event Not Recognised\nEnd If\n")


def _event_manifest(storm: StormResult, kind: RainKind) -> dict[str, object]:
    selected = storm.gross_mm if kind == "gross" else storm.excess_mm
    if selected is None:
        msg = "Missing rainfall series"
        raise ValueError(msg)
    initial, continuing = _loss_values(storm, kind)
    curve = asdict(storm.curve)
    if storm.curve.evidence is None:
        del curve["evidence"]
    return {
        "curve": curve,
        "duration_min": storm.duration_min,
        "timestep_min": storm.timestep_min,
        "loading": storm.loading,
        "arf_override": storm.arf_override,
        "gross_burst_mm": storm.burst_total_mm,
        "gross_total_mm": fsum(storm.gross_mm),
        "exported_total_mm": fsum(selected),
        "preburst_mm": storm.preburst_mm,
        "preburst_intervals": storm.preburst_intervals,
        "loss_selection": asdict(storm.loss_selection) if storm.loss_selection is not None else None,
        "applied_losses": asdict(storm.applied_losses) if storm.applied_losses is not None else None,
        "model_il_mm": initial,
        "model_cl_mm_per_hour": continuing,
        "depth_checks": [asdict(check) for check in storm.depth_checks],
    }


def write_tuflow_bundle(folder: Path, storms: Mapping[str, StormResult], *, boundary_name: str, kind: RainKind) -> None:
    """Create a new bundle, one CSV per event; never change an existing model.

    TRD sets loss variables only; it does not edit materials or soils.
    Gross mode requires ordinary IL/CL. Excess mode sets both model loss
    variables to zero. Native Global Rainfall with IL/CL can split the
    crossing interval at IL exhaustion; the precomputed excess CSV holds
    its average rate over the whole interval. Gross controls do not encode
    the Python crossing-bin convention.
    """
    _validate_bundle(storms, boundary_name, kind)
    manifest: dict[str, object] = {
        "rainfall_kind": kind,
        "boundary_name": boundary_name,
        "native_qualified": False,
        "events": {name: _event_manifest(storm, kind) for name, storm in storms.items()},
    }
    expected = _CONTROL_FILES | {f"rf_inflow/rain_{name}.csv" for name in storms}
    with staged_new_output(folder) as staged:
        inflow = staged / "rf_inflow"
        inflow.mkdir(parents=True)
        for name, storm in storms.items():
            write_tuflow_csv(inflow / f"rain_{name}.csv", {"Rainfall": storm}, kind=kind)
        _write_controls(staged, storms, boundary_name, kind)
        check_storm_files(staged, expected)
        manifest["sha256"] = {name: hash_file(staged / name).hex() for name in sorted(expected)}
        with (staged / "manifest.json").open("x", encoding="utf-8") as stream:
            stream.write(json.dumps(manifest, indent=2, allow_nan=False) + "\n")


def validate_column_bundle(boundaries: Mapping[str, Mapping[str, StormResult]], *, kind: RainKind) -> None:
    """Check common event axis and representability by global event IL/CL."""
    if not boundaries or len({name.casefold() for name in boundaries}) != len(boundaries):
        msg = "Unique nonempty rainfall boundary names required"
        raise ValueError(msg)
    first = next(iter(boundaries.values()))
    for boundary, storms in boundaries.items():
        if boundary.casefold() == "bc_dbase":
            msg = "Rainfall boundary conflicts with reserved bc_dbase.csv"
            raise ValueError(msg)
        _validate_bundle(storms, boundary, kind)
        if tuple(storms) != tuple(first):
            msg = "Combined rainfall boundaries must share an identical ordered event axis"
            raise ValueError(msg)
        for event, storm in storms.items():
            if _loss_values(storm, kind) != _loss_values(first[event], kind):
                msg = f"Combined global rainfall losses differ for {event}; use independent or excess export"
                raise ValueError(msg)


def write_column_bundle(folder: Path, boundaries: Mapping[str, Mapping[str, StormResult]], *, kind: RainKind) -> None:
    """Write one column-oriented CSV per site and shared BC/TEF candidate controls.

    The caller must explicitly connect the TRD variables to global rainfall
    losses; differing gross loss values are rejected, not mapped to materials.
    """
    validate_column_bundle(boundaries, kind=kind)
    with staged_new_output(folder) as staged:
        _write_columns(staged, boundaries, kind)
        check_storm_files(staged, column_bundle_files(boundaries))


def _write_columns(folder: Path, boundaries: Mapping[str, Mapping[str, StormResult]], kind: RainKind) -> None:
    folder.mkdir(exist_ok=False)
    first = next(iter(boundaries.values()))
    for boundary, storms in boundaries.items():
        write_tuflow_csv(folder / f"{boundary}.csv", storms, kind=kind)
    with (folder / "bc_dbase.csv").open("x", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["Name", "Source", "Column 1", "Column 2"])
        for boundary in boundaries:
            writer.writerow([boundary, f"{boundary}.csv", "Time", "~NSTORM~"])
    with (folder / "Event_File.tef").open("x", encoding="utf-8") as stream:
        for event in first:
            stream.write(f"Define Event == {event}\n    BC Event Source == ~NSTORM~ | {event}\nEnd Define\n\n")
    with (folder / "rainfall_losses.trd").open("x", encoding="utf-8") as stream:
        stream.write("! Candidate global rainfall loss variables; connect explicitly and review materials/soils.\n")
        if kind == "excess":
            stream.write("! Already binned excess: do not apply rainfall losses again. Review soil infiltration.\n")
        else:
            stream.write("! Native within-interval IL exhaustion differs from Python binned excess.\n")
        for index, (event, storm) in enumerate(first.items()):
            il, cl = _loss_values(storm, kind)
            stream.write(f"{'If' if index == 0 else 'Else If'} Event == {event}\n")
            stream.write(f"    Set Variable IL_RF == {il}\n    Set Variable CL_RF == {cl}\n")
            for boundary in boundaries:
                if boundary.casefold() != "rf":
                    stream.write(f"    Set Variable IL_{boundary} == {il}\n    Set Variable CL_{boundary} == {cl}\n")
        stream.write("Else\n    Pause == Nested Storm Event Not Recognised\nEnd If\n")
