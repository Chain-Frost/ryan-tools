r"""Calculate Pilbara flows from reviewed catchment CSV and write a new run directory.

Install the package providing these Ryan Tools hydrology modules before use.
Relative data paths use the working directory. Outputs require a new destination.
Example: python calculate_regional_flows.py --working-directory "D:\Projects\Flood study" --no-pause
"""

from pathlib import Path

WRAPPER_VERSION = "2026-12-17.1"
# Default to the copied script's folder, retaining mapped drive spelling.
WORKING_DIR = Path(__file__).absolute().parent
# Reviewed catchment CSV.
INPUTS = Path("catchments_reviewed.csv")
# New calculation directory.
OUTPUT = Path("native_run")
# Optional reviewed RFFE CSV, never fetched online.
RFFE_RESULTS: Path | None = None
# Allow review-only sample extrapolation.
ALLOW_EXTRAPOLATION = False

import argparse
import logging

from ryan_library.functions.wrapper_utils import change_working_directory, pause_console, print_wrapper_banner
from ryan_library.orchestrators.hydrology.regional_flow_workflow import run_workflow


def main(args: argparse.Namespace | None = None) -> int:
    """Run the workflow with effective command-line overrides."""
    if args is None:
        args = _arguments()
    print_wrapper_banner(
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        wrapper_source="hydrology-python/calculate_regional_flows.py",
    )
    if not change_working_directory(target_dir=args.working_directory):
        return 1
    try:
        result = run_workflow(
            args.inputs, args.output, rffe_results=args.rffe_results, allow_extrapolation=args.allow_extrapolation
        )
    except Exception:
        logging.exception("Processing failed")
        return 1
    print(result)
    return 0


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--working-directory", type=Path, default=WORKING_DIR, help="Existing project folder")
    parser.add_argument("--inputs", type=Path, default=INPUTS, help="Reviewed catchment CSV")
    parser.add_argument("--output", type=Path, default=OUTPUT, help="New calculation directory")
    parser.add_argument(
        "--rffe-results", type=Path, default=RFFE_RESULTS, help="Optional reviewed RFFE CSV, never fetched online"
    )
    parser.add_argument(
        "--allow-extrapolation",
        action=argparse.BooleanOptionalAction,
        default=ALLOW_EXTRAPOLATION,
        help="Allow review-only sample extrapolation",
    )
    parser.add_argument("--no-pause", action="store_true", help="Exit immediately for automated runs")
    return parser.parse_args()


if __name__ == "__main__":
    options = _arguments()
    status = main(options)
    if not options.no_pause and status == 0:
        pause_console()
    raise SystemExit(status)
