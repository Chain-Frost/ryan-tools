r"""Batch-submit catchments to the Australian RFFE web service.

The script reads ``input_catchments.csv``, sends each catchment to the Regional
Flood Frequency Estimation (RFFE) service, extracts the result tables embedded
in the returned HTML, and combines the responses into CSV files. Catchments are
processed sequentially using one reusable HTTP session.

Input file
----------
The input directory must contain a CSV named ``input_catchments.csv`` with
these columns:

``Catchment``
    Unique catchment name. A blank value becomes ``Catchment_<row number>``.
    Use a filesystem-safe value because it is also used in a raw-output filename.
``AreaKm2``
    Catchment area in square kilometres.
``OutletX`` / ``OutletY``
    Outlet longitude and latitude in decimal degrees.
``CentroidX`` / ``CentroidY``
    Catchment-centroid longitude and latitude in decimal degrees.

Example input::

    Catchment,AreaKm2,OutletX,OutletY,CentroidX,CentroidY
    GoldenEagles,211.52,120.1088,-21.9645,120.1194,-22.0615

Running the script
------------------
Both directories default to the folder containing this script. Supplying an
input directory does not change the default output directory, so specify both
when the files should remain together::

    python RFFE_batch_calc.py --input-dir "C:\RFFE\input" --output-dir "C:\RFFE\output"

Use ``python RFFE_batch_calc.py --help`` for all options. ``--log-level`` accepts
``DEBUG``, ``INFO``, ``WARNING``, or ``ERROR``.

Outputs
-------
The output directory is created when required. Depending on the service
response, the script writes:

* ``<Catchment>_rffe.txt`` - raw HTML returned for each successful request.
* ``rffe_results.csv`` - combined records from the service's ``results`` table.
* ``all_catchment_results.csv`` - combined records from
  ``allCatchmentResults``.
* ``failed_catchments.csv`` - catchments whose request or response validation
  failed.

Use --evidence to retain rffe_evidence.json with submitted location data.

Operational notes
-----------------
Use only authorised locations. This sends HTTPS POST requests without redirects.
Existing results require a fresh output directory. Empty or malformed results fail.
"""

from pathlib import Path

WRAPPER_VERSION = "2026-12-20.1"
# Read input_catchments.csv beside this script unless overridden.
DEFAULT_INPUT_DIR = Path(__file__).absolute().parent
# Choose a fresh destination for each run.
DEFAULT_OUTPUT_DIR = DEFAULT_INPUT_DIR
CONSOLE_LOG_LEVEL = "INFO"
PAUSE_ON_FINISH = True
# Include submitted coordinates, timing and file digests in a local JSON record.
INCLUDE_EVIDENCE = False

import argparse

from loguru import logger

from ryan_library.functions.loguru_helpers import setup_logger
from ryan_library.functions.wrapper_utils import pause_console, print_wrapper_banner
from ryan_library.orchestrators.hydrology.rffe_workflow import run_batch


def main(args: argparse.Namespace | None = None) -> int:
    if args is None:
        args = _arguments()
    print_wrapper_banner(
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        wrapper_source="hydrology-python/RFFE_batch_calc.py",
    )
    setup_logger(console_log_level=args.log_level, log_file=None)

    inp: Path = (args.input_dir or DEFAULT_INPUT_DIR).absolute()
    out: Path = (args.output_dir or DEFAULT_OUTPUT_DIR).absolute()
    try:
        return run_batch(inp, out, include_evidence=args.evidence)
    except (OSError, ValueError, KeyError) as exc:
        logger.error("RFFE batch failed: {}", exc)
        return 1


def _arguments() -> argparse.Namespace:
    p = argparse.ArgumentParser("Batch-process RFFE catchments.")
    p.add_argument("--input-dir", type=Path, help="Folder with input_catchments.csv")
    p.add_argument("--output-dir", type=Path, help="Folder for CSV outputs")
    p.add_argument(
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default=CONSOLE_LOG_LEVEL,
        help="Console log level",
    )
    p.add_argument(
        "--evidence",
        action=argparse.BooleanOptionalAction,
        default=INCLUDE_EVIDENCE,
        help="Save request fields including coordinates and output hashes",
    )
    p.add_argument("--no-pause", action="store_true", help="Disable the console pause")
    return p.parse_args()


if __name__ == "__main__":
    options = _arguments()
    status = main(options)
    if PAUSE_ON_FINISH and not options.no_pause and status == 0:
        pause_console()
    raise SystemExit(status)
