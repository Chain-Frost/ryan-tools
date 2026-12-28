r"""Review longitudinal profiles, road sags or paired terrain change.

Edit the settings or run with CLI overrides, for example:
    py -3.14 review_profiles_and_terrain.py --working-directory E:\Model --mode profiles
        --lines route.gpkg --terrain ground.tif --vertical-datum AHD
        --case 1pct design_h.tif --output review_1pct --write --no-pause
"""

from __future__ import annotations

from pathlib import Path
from typing import Literal

WRAPPER_VERSION = "2026-12-22.1"
WRAPPER_SOURCE = "TUFLOW-python/raster_processing/review_profiles_and_terrain.py"

WORKING_DIR = Path()
MODE: Literal["profiles", "terrain"] = "profiles"
LINES: Path | None = None
LAYER: str | None = None
ID_FIELD = "Code"
TERRAIN: Path | None = None
VERTICAL_DATUM: str | None = None
WATER_LEVEL_CASES: list[list[str]] = []  # Each entry is [case name, water level TIFF].
CONCURRENT_CASES: list[list[str]] = []  # Each entry is [case name, water level TIFF, simultaneous speed TIFF].
SPACING_M: float | None = None
SAMPLING: Literal["bilinear_masked", "bilinear", "nearest"] = "bilinear_masked"
ROAD_LOW_POINTS = False
BASE_TERRAIN: Path | None = None
REVISED_TERRAIN: Path | None = None
OUTPUT: Path | None = None  # Path to a new directory. Its parent must exist.
WRITE = False
CONSOLE_LOG_LEVEL = "INFO"
PAUSE_ON_FINISH = True

import argparse
import json
from typing import cast

from loguru import logger
from pandas import DataFrame

from ryan_library.functions.delivery_spatial import raster_change_table
from ryan_library.functions.file_publication import staged_new_output
from ryan_library.functions.gdal.profiling import SamplingMethod
from ryan_library.functions.loguru_helpers import configure_serial_logging
from ryan_library.functions.wrapper_utils import add_execution_cli_arguments, pause_console, print_wrapper_banner
from ryan_library.orchestrators.tuflow.longitudinal_review import ProfileCase, publish_longitudinal_review


def _configured_path(value: Path | str | None, flag: str, directory: Path) -> Path:
    if value is None or not str(value).strip():
        msg = f"Supply {flag} as a path relative to {directory} or as an absolute path"
        raise ValueError(msg)
    return (directory / value).absolute()


def _cases(values: list[list[str]], *, concurrent: bool, directory: Path) -> list[ProfileCase]:
    flag = "--concurrent-case" if concurrent else "--case"
    cases: list[ProfileCase] = []
    for fields in values:
        if len(fields) != (3 if concurrent else 2):
            msg = f"{flag} requires a name, a water level TIFF and, for a concurrent case, a speed TIFF"
            raise ValueError(msg)
        speed = _configured_path(fields[2], flag, directory) if concurrent else None
        cases.append(ProfileCase(fields[0], _configured_path(fields[1], flag, directory), speed))
    return cases


def _terrain_receipt(table: DataFrame) -> dict[str, object]:
    rows = {str(row["terrain_change"]): row for row in table.to_dict(orient="records")}
    cut = -float(rows["cut"]["signed_volume_m3"]) if "cut" in rows else 0.0
    fill = float(rows["fill"]["signed_volume_m3"]) if "fill" in rows else 0.0
    paired_cells = sum(int(rows[name]["cell_count"]) for name in ("cut", "unchanged", "fill") if name in rows)
    return {
        "schema_version": 1,
        "paired_cells": paired_cells,
        "cut_m3": cut,
        "fill_m3": fill,
        "net_fill_minus_cut_m3": fill - cut,
        "coverage": list(rows.values()),
    }


def _review_terrain(pair: tuple[Path, Path], vertical_datum: str | None, destination: Path | None) -> dict[str, object]:
    if destination is None:
        return _terrain_receipt(raster_change_table(terrain=pair, terrain_vertical_datum=vertical_datum))
    with staged_new_output(destination) as stage:
        stage.mkdir()
        table = raster_change_table(
            terrain=pair, terrain_vertical_datum=vertical_datum, terrain_difference=stage / "difference.tif"
        )
        receipt = _terrain_receipt(table)
        (stage / "summary.json").write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    return receipt


def main(args: argparse.Namespace) -> int:
    """Validate inputs and preview or publish the requested review."""
    print_wrapper_banner(wrapper_source=WRAPPER_SOURCE, wrapper_file=Path(__file__), wrapper_version=WRAPPER_VERSION)
    try:
        configure_serial_logging(console_log_level=args.console_log_level or CONSOLE_LOG_LEVEL)
        directory = Path(args.working_directory or WORKING_DIR).absolute()
        if not directory.is_dir():
            msg = f"Working directory does not exist: {directory}"
            raise ValueError(msg)
        requested_write = WRITE if args.write is None else args.write
        output = _configured_path(args.output or OUTPUT, "--output", directory) if requested_write else None
        datum = VERTICAL_DATUM if args.vertical_datum is None else cast("str", args.vertical_datum)
        mode = args.mode or MODE
        if mode == "profiles":
            if datum is None:
                msg = "Supply --vertical-datum, for example --vertical-datum AHD"
                raise ValueError(msg)
            cases = _cases(WATER_LEVEL_CASES if args.case is None else args.case, concurrent=False, directory=directory)
            cases += _cases(
                CONCURRENT_CASES if args.concurrent_case is None else args.concurrent_case,
                concurrent=True,
                directory=directory,
            )
            result = publish_longitudinal_review(
                _configured_path(args.lines or LINES, "--lines", directory),
                _configured_path(args.terrain or TERRAIN, "--terrain", directory),
                output,
                layer=args.layer if args.layer is not None else LAYER,
                id_field=args.id_field if args.id_field is not None else ID_FIELD,
                vertical_datum=datum,
                cases=cases,
                spacing_m=args.spacing if args.spacing is not None else SPACING_M,
                method=cast("SamplingMethod", args.sampling or SAMPLING),
                include_sags=ROAD_LOW_POINTS if args.road_low_points is None else args.road_low_points,
            )
            logger.success("Checked {} profile alignments", len(result))
        elif mode == "terrain":
            pair = (
                _configured_path(args.base or BASE_TERRAIN, "--base", directory),
                _configured_path(args.revised or REVISED_TERRAIN, "--revised", directory),
            )
            summary = _review_terrain(pair, datum, output)
            logger.success(
                "{} paired cells. Cut {} m³, fill {} m³, net {} m³",
                summary["paired_cells"],
                summary["cut_m3"],
                summary["fill_m3"],
                summary["net_fill_minus_cut_m3"],
            )
        else:
            msg = f"Invalid mode {mode!r}. Choose profiles or terrain"
            raise ValueError(msg)
        if output is not None:
            logger.success("Published {}", output)
        else:
            logger.info("Preview complete. Use --write and --output to publish results")
    except (OSError, RuntimeError, ValueError, ArithmeticError) as exc:
        logger.error("Spatial review failed: {}", exc)
        return 1
    return 0


def _parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_execution_cli_arguments(parser)
    parser.add_argument("--mode", choices=("profiles", "terrain"), help="Select the review to run.")
    parser.add_argument("--lines", type=Path, help="Line GeoPackage for the profile alignment.")
    parser.add_argument("--layer", help="GeoPackage line layer. Omit to select a unique matching layer.")
    parser.add_argument("--id-field", help="Unique line identifier field.")
    parser.add_argument("--terrain", type=Path, help="Ground or crest surface for profiles.")
    parser.add_argument("--vertical-datum", help="Declare the common vertical datum and metre elevations.")
    parser.add_argument("--case", nargs=2, action="append", metavar=("NAME", "WATER"), help="Named water level TIFF.")
    parser.add_argument(
        "--concurrent-case",
        nargs=3,
        action="append",
        metavar=("NAME", "WATER", "SPEED"),
        help="Named simultaneous water level and speed TIFFs for an energy grade line.",
    )
    parser.add_argument("--spacing", type=float, help="Maximum profile station spacing in metres.")
    parser.add_argument("--sampling", choices=("bilinear_masked", "bilinear", "nearest"), help="Sampling method.")
    parser.add_argument("--road-low-points", action=argparse.BooleanOptionalAction, help="Export candidate road sags.")
    parser.add_argument("--base", type=Path, help="Base elevation raster for terrain comparison.")
    parser.add_argument("--revised", type=Path, help="Revised elevation raster for terrain comparison.")
    parser.add_argument("--output", type=Path, help="New output directory under an existing parent.")
    parser.add_argument("--write", action=argparse.BooleanOptionalAction, help="Publish outputs instead of previewing.")
    return parser.parse_args()


if __name__ == "__main__":
    arguments = _parse_arguments()
    result = main(arguments)
    print_wrapper_banner(
        wrapper_source=WRAPPER_SOURCE,
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        leading_blank_line=True,
    )
    if PAUSE_ON_FINISH and not arguments.no_pause:
        pause_console()
    raise SystemExit(result)
