r"""Delineate reporting outlets from a DEM stack or export independently reviewed inputs.

Install the package providing these Ryan Tools hydrology modules before use.
Relative data paths use the working directory. Outputs require a new destination.
Example: python characterise_catchments.py --working-directory "D:\Projects\Flood study" --no-pause
"""

from pathlib import Path

WRAPPER_VERSION = "2026-12-20.1"
# Default to the copied script's folder, retaining mapped drive spelling.
WORKING_DIR = Path(__file__).absolute().parent
# Set both paths to delineate catchments. Leave both unset to export reviewed inputs.
NATIVE_CONFIG: Path | None = None
BRIDGE: Path | None = None
# Sealed native catchment directory.
RUN = Path("geometry")
# Engineering review CSV.
REVIEW = Path("geometry_review.csv")
# New handoff CSV.
OUTPUT = Path("catchments_reviewed.csv")
# Retain held IDs with blank calculation inputs.
INCLUDE_HELD = False

import argparse
import logging
import subprocess
import sys

from ryan_library.functions.hydrology.catchment_characterisation import export_reviewed, verified_files
from ryan_library.functions.wrapper_utils import change_working_directory, pause_console, print_wrapper_banner


def main(args: argparse.Namespace | None = None) -> int:
    """Run the workflow with effective command-line overrides."""
    if args is None:
        args = _arguments()
    print_wrapper_banner(
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        wrapper_source="hydrology-python/characterise_catchments.py",
    )
    if not change_working_directory(target_dir=args.working_directory):
        return 1
    try:
        if args.native_config is not None:
            if args.include_held or args.review is not None or args.output is not None:
                msg = "Review and export options require a completed native run"
                raise ValueError(msg)
            if args.bridge is None:
                msg = "Supply --bridge pointing to the trusted native_run.py from the regional incubation repository"
                raise ValueError(msg)
            subprocess.run(  # noqa: S603 - Run the explicitly selected trusted bridge with this interpreter.
                [
                    sys.executable,
                    str(args.bridge),
                    "--installed",
                    "--config",
                    str(args.native_config),
                    "--output",
                    str(args.run),
                ],
                check=True,
            )
            verified_files(args.run)
            print(f"Review outlet geometry and EAS before completing {args.run / 'review_template.csv'}")
            return 0
        if args.bridge is not None:
            msg = "--bridge requires --native-config"
            raise ValueError(msg)
        result = export_reviewed(args.run, args.review or REVIEW, args.output or OUTPUT, include_held=args.include_held)
    except Exception:
        logging.exception("Processing failed")
        return 1
    print(result)
    return 0


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--working-directory", type=Path, default=WORKING_DIR, help="Existing project folder")
    parser.add_argument(
        "--native-config", type=Path, default=NATIVE_CONFIG, help="Run the ordered DEM and outlet settings in this JSON"
    )
    parser.add_argument(
        "--bridge", type=Path, default=BRIDGE, help="Trusted native_run.py from the regional incubation repository"
    )
    parser.add_argument("--run", type=Path, default=RUN, help="New native directory or sealed input for export")
    parser.add_argument("--review", type=Path, help="Engineering review CSV")
    parser.add_argument("--output", type=Path, help="New handoff CSV")
    parser.add_argument(
        "--include-held",
        action=argparse.BooleanOptionalAction,
        default=INCLUDE_HELD,
        help="Retain held IDs with blank calculation inputs",
    )
    parser.add_argument("--no-pause", action="store_true", help="Exit immediately for automated runs")
    return parser.parse_args()


if __name__ == "__main__":
    options = _arguments()
    status = main(options)
    if not options.no_pause and status == 0:
        pause_console()
    raise SystemExit(status)
