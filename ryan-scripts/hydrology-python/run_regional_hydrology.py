r"""Run an offline project JSON and publish its reviewed results, workbook and manifest.

Install the package providing these Ryan Tools hydrology modules before use.
Relative data paths use the working directory. Outputs require a new destination.
Example: python run_regional_hydrology.py --working-directory "D:\Projects\Flood study" --no-pause
"""

from pathlib import Path

WRAPPER_VERSION = "2026-12-21.1"
# Default to the copied script's folder, retaining mapped drive spelling.
WORKING_DIR = Path(__file__).absolute().parent
# Project configuration with reviewed input hashes.
CONFIG = Path("project.json")
REPORT_FORMAT = "consolidated"

import argparse
import logging

from ryan_library.functions.wrapper_utils import change_working_directory, pause_console, print_wrapper_banner
from ryan_library.orchestrators.hydrology.regional_hydrology_workflow import run_project


def main(args: argparse.Namespace | None = None) -> int:
    """Run the workflow with effective command-line overrides."""
    if args is None:
        args = _arguments()
    print_wrapper_banner(
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        wrapper_source="hydrology-python/run_regional_hydrology.py",
    )
    if not change_working_directory(target_dir=args.working_directory):
        return 1
    try:
        result = run_project(args.config, report_format=args.report_format)
    except Exception:
        logging.exception("Processing failed")
        return 1
    print(result)
    return 0


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--working-directory", type=Path, default=WORKING_DIR, help="Existing project folder")
    parser.add_argument("--config", type=Path, default=CONFIG, help="Project configuration with reviewed input hashes")
    parser.add_argument(
        "--report-format",
        choices=("consolidated", "legacy"),
        default=REPORT_FORMAT,
        help="One consolidated workbook (default) or legacy audit layout",
    )
    parser.add_argument("--no-pause", action="store_true", help="Exit immediately for automated runs")
    return parser.parse_args()


if __name__ == "__main__":
    options = _arguments()
    status = main(options)
    if not options.no_pause and status == 0:
        pause_console()
    raise SystemExit(status)
