"""Review isolated extrema, paired changes or critical duration margins. See --help."""

from pathlib import Path

WRAPPER_VERSION = "2026-12-22.1"
INPUTS: list[Path] = []  # Launch-directory paths in order. Differences are second minus first.
OUTPUT_FOLDER: Path | None = None  # Must be new.
MODE = "extrema"  # extrema, difference or duration
UNIT: str | None = None  # e.g. m, m/s
LIMIT: float | None = None  # Absolute contrast/change or inclusive near-winner margin.
MINUTES: list[int] = []  # Only for duration mode, in the same order as INPUTS.
PAUSE_ON_FINISH = False

import argparse

from ryan_library.functions.tuflow.grid_review import review_grids
from ryan_library.functions.wrapper_utils import pause_console, print_wrapper_banner


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", nargs="+", type=Path, default=INPUTS, required=not INPUTS)
    parser.add_argument("--output-folder", type=Path, default=OUTPUT_FOLDER, required=OUTPUT_FOLDER is None)
    parser.add_argument("--mode", choices=("extrema", "difference", "duration"), default=MODE)
    parser.add_argument("--unit", default=UNIT, required=UNIT is None)
    parser.add_argument("--limit", type=float, default=LIMIT, required=LIMIT is None)
    parser.add_argument("--minutes", type=int, nargs="*", default=MINUTES)
    parser.add_argument("--pause", action=argparse.BooleanOptionalAction, default=PAUSE_ON_FINISH)
    args = parser.parse_args()
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/raster_processing/review_hydraulic_grids.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
    )
    try:
        count = review_grids(
            args.inputs, args.output_folder, mode=args.mode, limit=args.limit, unit=args.unit, minutes=args.minutes
        )
        print(f"Evaluated {count} cells. Review {args.output_folder / 'review.tif'}")
    except (ValueError, OSError, FloatingPointError) as exc:
        print(f"Grid review failed: {exc}")
        return 1
    finally:
        if args.pause:
            pause_console()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
