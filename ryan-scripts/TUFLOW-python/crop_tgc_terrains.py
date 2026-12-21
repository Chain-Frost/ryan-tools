r"""Crop a scenario's ordered TUFLOW terrain stack while retaining buffered seams.

PyTUFLOW evaluates ``If Scenario`` scopes for every ``Read Grid Zpts`` command.
The selected rasters are clipped to one analysis box and lower-priority data is
removed where later terrain provides coverage.  Each layer retains a configurable
buffer around its uniquely required area so adjacent rasters still overlap.

The shipped settings are plan-only.  ``--write`` creates new rasters, a new TGC
beside the source TGC, and a JSON manifest.  It never edits or overwrites inputs.

Example::

    python crop_tgc_terrains.py --tgc model\GEOM_01.tgc --scenario EXG \
        --bounds 700000 7400000 750000 7450000 --crs EPSG:28350 \
        --buffer 50 --output-dir terrain\cropped_EXG --write --no-pause
"""

from __future__ import annotations

# Rasterio, GeoPandas and PyTUFLOW do not currently expose complete type information.
# pyright: reportMissingTypeStubs=false, reportUnknownArgumentType=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownParameterType=false, reportAttributeAccessIssue=false
# pyright: reportCallIssue=false, reportGeneralTypeIssues=false
from pathlib import Path

WRAPPER_VERSION = "2026-12-21.1"

TGC = Path("model/GEOM_01.tgc")
SCENARIO = "EXG"
BOUNDS: tuple[float, float, float, float] | None = None
CRS = "EPSG:28350"
SEAM_BUFFER_METRES = 50.0
PLANNING_RESOLUTION_METRES = 10.0
OUTPUT_DIRECTORY = Path("terrain/cropped_EXG")
OUTPUT_PROFILE = "tuflow"
WRITE = False
PAUSE_ON_FINISH = True

import argparse
import json
import os
import re
import sys
from collections.abc import Sequence
from dataclasses import asdict
from typing import Any

from pytuflow import TGC as PyTuflowTGC
from pytuflow import Context

from ryan_library.functions.gdal.raster_processing import geotiff_creation_options
from ryan_library.functions.gdal.terrain_crop import (
    AnalysisBounds,
    PlannedLayer,
    PlanningGrid,
    TerrainLayer,
    build_plan,
    write_coverage_qa,
    write_layer,
)


def _absolute(path: Path, base: Path | None = None) -> Path:
    candidate = path if path.is_absolute() else (base or Path.cwd()) / path
    return candidate.absolute()


def _normalise_scenario(value: str) -> str:
    scenario = value.strip()
    if not scenario or re.search(r"\s", scenario):
        message = f"SCENARIO must be one non-blank TUFLOW scenario value, received {value!r}"
        raise ValueError(message)
    return scenario


def _load_active_variables(model: Any, context: Any) -> None:
    variables: dict[str, str] = {}
    for variable_input in model.find_input(lhs="set variable", recursive=True):
        if context.in_context_by_scope(variable_input.scope):
            name, value = variable_input.command().parse_variable()
            variables[str(name)] = str(value)
    context.load_variables(variables)


def resolve_terrain_layers(tgc_path: Path, scenario: str) -> list[TerrainLayer]:
    """Use PyTUFLOW to select ordered terrain reads for one scenario value."""
    absolute_tgc = _absolute(tgc_path)
    if not absolute_tgc.is_file():
        message = f"TGC does not exist: {absolute_tgc}"
        raise FileNotFoundError(message)

    model = PyTuflowTGC(absolute_tgc)
    if not model.loaded:
        message = f"PyTUFLOW could not load TGC: {absolute_tgc}"
        raise ValueError(message)
    context = Context(f"-s1 {_normalise_scenario(scenario)}", config=model.config)
    context.file_resolution = "deferred"
    _load_active_variables(model, context)

    selected: list[TerrainLayer] = []
    for build_input in model.find_input(lhs="Read Grid Zpts", recursive=True):  # pyright: ignore[reportArgumentType]
        if not context.in_context_by_scope(build_input.scope):
            continue
        if build_input.trd is not None:
            message = (
                f"Terrain commands in Read File includes are not supported: {build_input.trd}. "
                "Move active Read Grid Zpts commands into the root TGC before cropping."
            )
            raise ValueError(message)
        run_input = build_input.context(context=context)
        file_references = getattr(run_input, "file_references", None)
        if file_references is None:
            message = (
                "Incompatible PyTUFLOW build: terrain cropping requires InputRunState.file_references. "
                "From the Ryan Tools repository root, use the same Python interpreter to run "
                "'python -m pip install --force-reinstall --no-deps -r repo-scripts/pytuflow-requirement.txt', "
                "then verify the installed wheel provenance with "
                "'python repo-scripts/vendor_pytuflow_wheel.py --installed'. "
                "Different builds can report the same version."
            )
            raise RuntimeError(message)
        references: tuple[Any, ...] = tuple(file_references)
        if not references:
            message = f"Line {run_input.line_number} has no resolved raster reference: {run_input.rhs}"
            raise ValueError(message)
        if len(references) > 2:
            message = f"Line {run_input.line_number} has unsupported extra references: {run_input.rhs}"
            raise ValueError(message)

        source = _absolute(Path(str(references[0].path_pattern)))
        mask_path = _absolute(Path(str(references[1].path_pattern))) if len(references) == 2 else None
        source_expression = str(run_input.rhs).split("|", maxsplit=1)[0].strip()
        selected.append(
            TerrainLayer(
                order=len(selected) + 1,
                line_number=int(run_input.line_number),
                source=source,
                mask=mask_path,
                source_expression=source_expression,
                command_text=str(run_input.command()).strip(),
            )
        )

    if not selected:
        message = f"No active Read Grid Zpts commands found for scenario {scenario!r}"
        raise ValueError(message)
    return selected


def _patched_tgc_path(tgc_path: Path, scenario: str) -> Path:
    return tgc_path.with_name(f"{tgc_path.stem}_{scenario}_cropped{tgc_path.suffix}")


def _write_patched_tgc(tgc_path: Path, scenario: str, plan: Sequence[PlannedLayer]) -> Path:
    destination = _patched_tgc_path(tgc_path, scenario)
    if destination.exists():
        message = f"Patched TGC already exists: {destination}"
        raise FileExistsError(message)
    lines = tgc_path.read_text(encoding="utf-8-sig").splitlines(keepends=True)
    for planned in plan:
        index = planned.layer.line_number - 1
        if index < 0 or index >= len(lines):
            message = f"PyTUFLOW line number is outside the TGC: {planned.layer.line_number}"
            raise ValueError(message)
        if planned.omitted:
            lines[index] = f"! Omitted by terrain crop: {lines[index].lstrip()}"
            continue
        relative = os.path.relpath(planned.output, start=tgc_path.parent).replace("/", "\\")
        if planned.layer.source_expression not in lines[index]:
            message = (
                f"Could not safely replace terrain path on TGC line {planned.layer.line_number}: "
                f"{planned.layer.source_expression!r}"
            )
            raise ValueError(message)
        lines[index] = lines[index].replace(planned.layer.source_expression, relative, 1)
    with destination.open("x", encoding="utf-8", newline="") as output:
        output.write("".join(lines))
    return destination


def _manifest_payload(
    tgc_path: Path,
    patched_tgc: Path | None,
    scenario: str,
    bounds: AnalysisBounds,
    grid: PlanningGrid,
    seam_buffer: float,
    plan: Sequence[PlannedLayer],
) -> dict[str, Any]:
    return {
        "tool": "crop_tgc_terrains.py",
        "wrapper_version": WRAPPER_VERSION,
        "source_tgc": str(tgc_path),
        "patched_tgc": str(patched_tgc) if patched_tgc else None,
        "scenario_flag": f"-s1 {scenario}",
        "bounds": asdict(bounds),
        "crs": grid.crs,
        "planning_resolution_metres": grid.resolution,
        "seam_buffer_metres": seam_buffer,
        "output_raster_profile": {
            "name": OUTPUT_PROFILE,
            "creation_options": geotiff_creation_options(OUTPUT_PROFILE, "ALL_CPUS"),
        },
        "layers": [
            {
                "order": item.layer.order,
                "line_number": item.layer.line_number,
                "source": str(item.layer.source),
                "mask": str(item.layer.mask) if item.layer.mask else None,
                "output": None if item.omitted else str(item.output),
                "active_planning_cells": item.active_cells,
                "unique_responsibility_cells": item.responsibility_cells,
                "retained_planning_cells": item.retained_cells,
                "omitted": item.omitted,
            }
            for item in plan
        ],
    }


def _check_write_targets(tgc_path: Path, scenario: str, output_directory: Path, plan: Sequence[PlannedLayer]) -> None:
    targets = [item.output for item in plan if not item.omitted]
    targets.extend(
        (
            _patched_tgc_path(tgc_path, scenario),
            output_directory / "terrain_crop_manifest.json",
            output_directory / "terrain_coverage_qa.gpkg",
        )
    )
    existing = [path for path in targets if path.exists()]
    if existing:
        listing = "\n".join(f"  {path}" for path in existing)
        message = f"Refusing to overwrite existing outputs:\n{listing}"
        raise FileExistsError(message)


def run(
    *,
    tgc_path: Path,
    scenario: str,
    bounds: AnalysisBounds,
    crs: str,
    seam_buffer: float,
    planning_resolution: float,
    output_directory: Path,
    write: bool,
) -> dict[str, Any]:
    """Plan or write a single-scenario terrain crop workflow."""
    bounds.validate()
    absolute_tgc = _absolute(tgc_path)
    absolute_output = _absolute(output_directory)
    layers = resolve_terrain_layers(absolute_tgc, scenario)
    grid, plan = build_plan(layers, absolute_output, bounds, crs, planning_resolution, seam_buffer)

    patched_tgc: Path | None = None
    if write:
        _check_write_targets(absolute_tgc, scenario, absolute_output, plan)
        absolute_output.mkdir(parents=True, exist_ok=True)
        for item in plan:
            if not item.omitted:
                write_layer(item, grid, bounds, output_profile=OUTPUT_PROFILE)
        qa = write_coverage_qa(absolute_output, grid, bounds, plan)
        if qa["lost_original_planning_cells"] or qa["final_uncovered_planning_cells"]:
            message = (
                "Unsafe terrain crop: valid original coverage was lost or required coverage is missing "
                f"(lost={qa['lost_original_planning_cells']}, "
                f"uncovered={qa['final_uncovered_planning_cells']}). "
                f"QA preserved at {qa['gpkg']}; patched TGC was not published."
            )
            raise ValueError(message)
        patched_tgc = _write_patched_tgc(absolute_tgc, scenario, plan)
        payload = _manifest_payload(absolute_tgc, patched_tgc, scenario, bounds, grid, seam_buffer, plan)
        payload["coverage_qa"] = qa
        manifest = absolute_output / "terrain_crop_manifest.json"
        with manifest.open("x", encoding="utf-8") as output:
            output.write(json.dumps(payload, indent=2))
        return payload
    payload = _manifest_payload(absolute_tgc, None, scenario, bounds, grid, seam_buffer, plan)
    payload["coverage_qa"] = None
    return payload


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Crop a PyTUFLOW-selected terrain stack with buffered overlap. Defaults to plan-only."
    )
    parser.add_argument("--tgc", type=Path, help=f"Geometry control file (default: {TGC})")
    parser.add_argument("--scenario", help=f"Single s1 scenario value (default: {SCENARIO})")
    parser.add_argument("--bounds", nargs=4, type=float, metavar=("XMIN", "YMIN", "XMAX", "YMAX"))
    parser.add_argument("--crs", help=f"Projected CRS for bounds and outputs (default: {CRS})")
    parser.add_argument(
        "--buffer",
        type=float,
        help=f"Seam allowance in metres (default: {SEAM_BUFFER_METRES})",
    )
    parser.add_argument(
        "--planning-resolution",
        type=float,
        help=f"Coverage-allocation grid size in metres (default: {PLANNING_RESOLUTION_METRES})",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        help=f"New raster directory (default: {OUTPUT_DIRECTORY})",
    )
    parser.add_argument("--write", action=argparse.BooleanOptionalAction, default=None)
    parser.add_argument("--pause", action=argparse.BooleanOptionalAction, default=None)
    return parser


def _pause(enabled: bool) -> None:
    if enabled and sys.stdin.isatty():
        input("Press Enter to close...")


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    tgc_path = args.tgc if args.tgc is not None else TGC
    scenario = args.scenario if args.scenario is not None else SCENARIO
    raw_bounds = tuple(args.bounds) if args.bounds is not None else BOUNDS
    crs = args.crs if args.crs is not None else CRS
    seam_buffer = args.buffer if args.buffer is not None else SEAM_BUFFER_METRES
    planning_resolution = (
        args.planning_resolution if args.planning_resolution is not None else PLANNING_RESOLUTION_METRES
    )
    output_directory = args.output_dir if args.output_dir is not None else OUTPUT_DIRECTORY
    write = args.write if args.write is not None else WRITE
    pause = args.pause if args.pause is not None else PAUSE_ON_FINISH

    print(f"crop_tgc_terrains.py {WRAPPER_VERSION}")
    try:
        if raw_bounds is None:
            message = "BOUNDS is required; set it near the top of the script or pass --bounds XMIN YMIN XMAX YMAX"
            raise ValueError(message)
        payload = run(
            tgc_path=tgc_path,
            scenario=scenario,
            bounds=AnalysisBounds(*raw_bounds),
            crs=crs,
            seam_buffer=seam_buffer,
            planning_resolution=planning_resolution,
            output_directory=output_directory,
            write=write,
        )
    # The CLI boundary reports failures from PyTUFLOW, GDAL, and file-system dependencies.
    except Exception as error:  # noqa: BLE001
        print(f"ERROR: {error}", file=sys.stderr)
        _pause(pause)
        return 1

    mode = "WROTE" if write else "PLAN ONLY"
    print(f"{mode}: {len(payload['layers'])} active terrain layer(s) for -s1 {scenario}")
    for layer in payload["layers"]:
        print(
            f"  {layer['order']:03d} line {layer['line_number']}: retained "
            f"{layer['retained_planning_cells']}/{layer['active_planning_cells']} planning cells -> "
            f"{layer['output'] or 'omitted'}"
        )
    if payload["patched_tgc"]:
        print(f"Patched TGC: {payload['patched_tgc']}")
    if payload["coverage_qa"] is not None:
        print(f"Terrain coverage QA: {payload['coverage_qa']['gpkg']}")
    _pause(pause)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
