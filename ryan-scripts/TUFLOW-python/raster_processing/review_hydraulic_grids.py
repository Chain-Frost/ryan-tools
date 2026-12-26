"""Review hydraulic grid anomalies, paired changes, durations or connected areas. See --help."""

from pathlib import Path

WRAPPER_VERSION = "2026-12-22.3"
INPUTS: list[Path] = []  # Launch-directory paths. Spatial mode takes existing review.tif files here.
OUTPUT_FOLDER: Path | None = None  # Must be new.
MODE = "extrema"  # extrema, difference, duration, checkerboard, gradient or spatial
UNIT: str | None = None  # e.g. m, m/s
LIMIT: float | None = None  # Source units per projected metre for gradient. Source units for other modes.
MINUTES: list[int] = []  # Only for duration mode, in the same order as INPUTS.
TIME_STEPS: list[float] = []  # Spatial anomaly reviews in increasing model timestep order.
TIME_UNIT: str | None = None  # e.g. s
MINIMUM_OCCURRENCES: int | None = None  # Default requires a flag at every supplied timestep.
WET: tuple[str, str, str, str] | None = None  # Depth path, reference-mask path, depth unit, wet threshold.
TERRAIN: tuple[str, str, str] | None = None  # Elevation path, elevation unit, crest contrast threshold.
PAUSE_ON_FINISH = False

import argparse

from fiona.errors import FionaError

from ryan_library.functions.tuflow.grid_review import REVIEW_MODES, review_grids
from ryan_library.functions.tuflow.spatial_grid_review import (
    AnomalyReview,
    TerrainReview,
    WetReview,
    review_spatial_grids,
)
from ryan_library.functions.wrapper_utils import pause_console, print_wrapper_banner


def _spatial(args: argparse.Namespace) -> None:
    if args.minutes is not None or args.unit is not None or args.limit is not None:
        msg = "Spatial mode reads anomaly units and limits from the review grids and takes no durations"
        raise ValueError(msg)
    steps = TIME_STEPS if args.time_steps is None else args.time_steps
    time_unit = TIME_UNIT if args.time_unit is None else args.time_unit
    minimum = MINIMUM_OCCURRENCES if args.minimum_occurrences is None else args.minimum_occurrences
    if not args.inputs and (steps or time_unit is not None or minimum is not None):
        msg = "Timestep settings require anomaly review grids in --inputs"
        raise ValueError(msg)
    anomalies = AnomalyReview(args.inputs, steps, time_unit, minimum) if args.inputs else None
    wet_values = args.wet if args.wet is not None else WET
    terrain_values = args.terrain if args.terrain is not None else TERRAIN
    wet = None
    terrain = None
    if wet_values is not None:
        depth, reference, unit, limit = wet_values
        wet = WetReview(Path(depth), Path(reference), unit, float(limit))
    if terrain_values is not None:
        elevation, unit, rise_limit = terrain_values
        terrain = TerrainReview(Path(elevation), unit, float(rise_limit))
    count = review_spatial_grids(args.output_folder, anomalies=anomalies, wet=wet, terrain=terrain)
    print(f"Mapped {count} findings in {args.output_folder / 'findings.gpkg'}")


def _local(args: argparse.Namespace) -> None:
    if any(
        value is not None
        for value in (args.time_steps, args.time_unit, args.minimum_occurrences, args.wet, args.terrain)
    ):
        msg = "Timestep, wet-area and terrain options require spatial mode"
        raise ValueError(msg)
    unit = UNIT if args.unit is None else args.unit
    limit = LIMIT if args.limit is None else args.limit
    if not args.inputs or unit is None or limit is None:
        msg = "This mode requires input grids, a unit and a limit"
        raise ValueError(msg)
    minutes = MINUTES if args.minutes is None else args.minutes
    count = review_grids(args.inputs, args.output_folder, mode=args.mode, limit=limit, unit=unit, minutes=minutes)
    print(f"Evaluated {count} cells. Review {args.output_folder / 'review.tif'}")
    if args.mode in ("checkerboard", "gradient"):
        print(f"Flagged locations are in {args.output_folder / 'flags.gpkg'}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--inputs", nargs="+", type=Path, default=INPUTS, help="Spatial mode takes anomaly review.tif files."
    )
    parser.add_argument("--output-folder", type=Path, default=OUTPUT_FOLDER, required=OUTPUT_FOLDER is None)
    parser.add_argument("--mode", choices=(*REVIEW_MODES, "spatial"), default=MODE)
    parser.add_argument("--unit", help="Unit of the source raster values.")
    parser.add_argument(
        "--limit",
        type=float,
        help="Nonnegative threshold in source units, or source units per projected metre in gradient mode.",
    )
    parser.add_argument("--minutes", type=int, nargs="*")
    parser.add_argument("--time-steps", type=float, nargs="+", help="Spatial-mode timestep values in input order.")
    parser.add_argument("--time-unit", help="Unit of the spatial-mode timestep values.")
    parser.add_argument("--minimum-occurrences", type=int, help="Flag count required for spatial persistence.")
    parser.add_argument("--wet", nargs=4, metavar=("DEPTH", "REFERENCE", "UNIT", "LIMIT"), help="Review wet areas.")
    parser.add_argument("--terrain", nargs=3, metavar=("ELEVATION", "UNIT", "LIMIT"), help="Review terrain crests.")
    parser.add_argument("--pause", action=argparse.BooleanOptionalAction, default=PAUSE_ON_FINISH)
    args = parser.parse_args()
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/raster_processing/review_hydraulic_grids.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
    )
    try:
        if args.mode == "spatial":
            _spatial(args)
        else:
            _local(args)
    except (ValueError, OSError, FloatingPointError, FionaError) as exc:
        print(f"Grid review failed: {exc}")
        return 1
    finally:
        if args.pause:
            pause_console()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
