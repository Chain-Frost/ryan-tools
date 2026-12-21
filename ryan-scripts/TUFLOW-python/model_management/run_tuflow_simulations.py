r"""Plan, check, export or run TUFLOW batches with the installed ryan-tools library.

Agents can use tuflow-runner --help directly. Preview a copied script with
python run_tuflow_simulations.py --tcf "runs/Model_~e1~.tcf" --e1 Q20 Q100 --gpu 0 1 --dry-run --compact --json
"""

from ryan_library.functions.tuflow import runner_settings as params

WRAPPER_VERSION = "2026-12-20.3"

# Leave both selections at None for CLI use. For editable examples see the TUFLOW README.
RUN_VARIABLES_RAW: dict[str, str | list[str]] | None = None  # e.g. {"e1": "Q20 Q100", "s1": "EXG"}
INPUT_FILES: params.InputFiles = None  # e.g. ["runs.bat", "extra.txt"] in TEXTFILES mode
TCF: params.PathLike | None = None  # Imported commands can supply their own TCFs.
MODE: params.SourceMode = params.SRC.PARAMETER_PRODUCT
PRIORITY_ORDER: str | None = None  # e.g. "e3 e2 e1" varies e3 slowest.
WORKING_DIR: params.PathLike | None = None  # Copied script folder, or current directory for tuflow-runner.
BATCH_NAME: str | None = None  # Set a distinct name per model version for TXT and Resume CSV in WORKING_DIR.
TUFLOW_EXE: params.PathLike = r"C:\TUFLOW\tuflow-2026.3\TUFLOW_iSP_w64.exe"
BATCH_COMMANDS = "-b"
OPERATION: params.RunMode = params.OP.PLAN  # RUN consumes licences and may overwrite model outputs.
CONTINUATION_MODE: params.ContMode = params.CONT.RESUME  # ALL resets the completion baseline.
EXPORT_COMMANDS = True  # Refresh command TXT for copied-script runs and preflight.
CHECK_INPUTS = True  # Advisory during runs. PREFLIGHT_ONLY checks strictly without launching.
PREFLIGHT_REPORT_CSV: params.PathLike | None = None
NEXT_RUN_FILE: params.PathLike | None = None  # Optional Python follow-up, even after child failures.

GPU_DEVICES: params.GPUS = "-pu0"  # ["-pu0", "-pu1"] for parallel runs, [["-pu0", "-pu1"]] for one run on both.
WAIT_FOR_AVAILABLE_GPU = True
GPU_CHECK_INTERVAL_SECONDS = 60.0
COMPUTATIONAL_PRIORITY: params.PrioritySetting = params.PRIO.LOW
MINIMIZE_ON_LAUNCH = True
WAIT_TIME_AFTER_RUN = 2.0  # Seconds between starts and after exits.
USE_LIVE_DASHBOARD = True
LIVE_REFRESH_PER_SECOND = 1.0
LIVE_MAX_ROWS = 10
MONITOR_PROGRESS = True
PROGRESS_POLL_INTERVAL_SECONDS = 10.0
SHOW_PROGRESS_DIAGNOSTICS = True
CONSOLE_LOG_LEVEL: params.LogLevel = params.LOG.INFO
PAUSE_ON_FINISH = True
COMPACT_OUTPUT = False  # Summary only. Hide the run list, dashboard, pause and child stdout.
JSON_OUTPUT = False  # One result on stdout, diagnostics on stderr, no dashboard or pause.

import argparse  # noqa: I001, RUF100
from pathlib import Path

from loguru import logger

from ryan_library.cli import tuflow_runner as runner
from ryan_library.functions.wrapper_utils import pause_console, print_wrapper_banner


def _banner(*, closing: bool = False) -> None:
    print_wrapper_banner(
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        wrapper_source="TUFLOW-python/model_management/run_tuflow_simulations.py",
        leading_blank_line=closing,
    )


def main(argv: list[str] | None = None, *, _parsed_arguments: argparse.Namespace | None = None) -> int:
    """Use this copy's settings and location without modifying the script."""
    arguments = _parsed_arguments if _parsed_arguments is not None else runner.parse_arguments(argv)
    show_banner = runner.show_banner(arguments, globals())
    if show_banner:
        _banner()
    try:
        return runner.execute(arguments, wrapper_file=Path(__file__).absolute(), defaults=globals())
    finally:
        if show_banner:
            _banner(closing=True)


def _cli_main(*, installed: bool = False) -> int:
    arguments = runner.parse_arguments(installed=installed)
    try:
        return main(_parsed_arguments=arguments)
    finally:
        logger.remove()
        if runner.should_pause(arguments, globals()):
            pause_console()


def cli() -> int:
    """Installed command uses project-local paths and never pauses by default."""
    return _cli_main(installed=True)


if __name__ == "__main__":
    raise SystemExit(_cli_main(installed=bool(__package__)))
