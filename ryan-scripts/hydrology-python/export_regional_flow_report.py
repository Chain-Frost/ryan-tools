r"""Export a verified calculation directory to a new Excel report directory.

Install the package providing these Ryan Tools hydrology modules before use.
Relative data paths use the working directory. Outputs require a new destination.
Example: python export_regional_flow_report.py --working-directory "D:\Projects\Flood study" --no-pause
"""

from pathlib import Path

WRAPPER_VERSION = "2026-12-17.1"
# Default to the copied script's folder, retaining mapped drive spelling.
WORKING_DIR = Path(__file__).absolute().parent
# Completed calculation directory.
SOURCE = Path("native_run")
# New workbook directory.
OUTPUT = Path("excel")
# Optional completed comparison directory.
COMPARISON: Path | None = None
# Include Ryan Tools column definitions.
DATA_DICTIONARY = True

import argparse
import logging

from ryan_library.functions.hydrology.regional_flow_reporting.excel import export
from ryan_library.functions.wrapper_utils import change_working_directory, pause_console, print_wrapper_banner


def main(args: argparse.Namespace | None = None) -> int:
    """Run the workflow with effective command-line overrides."""
    if args is None:
        args = _arguments()
    print_wrapper_banner(
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        wrapper_source="hydrology-python/export_regional_flow_report.py",
    )
    if not change_working_directory(target_dir=args.working_directory):
        return 1
    try:
        result = export(args.source, args.output, args.comparison, data_dictionary=args.data_dictionary)
    except Exception:
        logging.exception("Processing failed")
        return 1
    print(result)
    return 0


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--working-directory", type=Path, default=WORKING_DIR, help="Existing project folder")
    parser.add_argument("--source", type=Path, default=SOURCE, help="Completed calculation directory")
    parser.add_argument("--output", type=Path, default=OUTPUT, help="New workbook directory")
    parser.add_argument("--comparison", type=Path, default=COMPARISON, help="Optional completed comparison directory")
    parser.add_argument(
        "--data-dictionary",
        action=argparse.BooleanOptionalAction,
        default=DATA_DICTIONARY,
        help="Include Ryan Tools column definitions",
    )
    parser.add_argument("--no-pause", action="store_true", help="Exit immediately for automated runs")
    return parser.parse_args()


if __name__ == "__main__":
    options = _arguments()
    status = main(options)
    if not options.no_pause and status == 0:
        pause_console()
    raise SystemExit(status)
