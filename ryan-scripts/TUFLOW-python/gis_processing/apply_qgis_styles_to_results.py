# ryan-scripts\TUFLOW-python\gis_processing\apply_qgis_styles_to_results.py
"""Wrapper Script: TUFLOW Results Styling.

This script acts as a mutable wrapper for `ryan_library.orchestrators.tuflow.tuflow_results_styling`.
It writes adjacent QGIS style files (.qml) for matching TUFLOW results in the target directory.
Users can define custom QML overrides in the `user_qml_overrides` dictionary within this file.
GeoPackage layer styling, including 1d_ccA, is handled by the TUFLOW QGIS plugin.
If a configured style fails to apply, the script reports the file and returns exit code 1.
"""

from pathlib import Path

WRAPPER_VERSION = "2026-12-31.1"

CONSOLE_LOG_LEVEL = "INFO"
WORKING_DIR: Path = Path(__file__).absolute().parent
PAUSE_ON_FINISH = True

# User Overrides: Define your custom QML paths here
user_qml_overrides: dict[str, str] = {
    # "d_Max": "/path/to/custom/depth_for_legend_max2m.qml",
    # "h_Max": "/path/to/custom/hmax.qml",
    # Add other overrides as needed
}

import argparse

from loguru import logger

from ryan_library.functions.loguru_helpers import setup_logger
from ryan_library.functions.wrapper_utils import (
    CommonWrapperOptions,
    add_execution_cli_arguments,
    change_working_directory,
    parse_common_cli_arguments,
    pause_console,
    print_wrapper_banner,
)
from ryan_library.orchestrators.tuflow.tuflow_results_styling import TUFLOWResultsStyler


def main(*, console_log_level: str | None = None, working_directory: Path | None = None) -> int:
    """Apply QGIS styles and return exit code 1 if any selected file fails."""
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/gis_processing/apply_qgis_styles_to_results.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
    )
    try:
        with setup_logger(console_log_level=console_log_level or CONSOLE_LOG_LEVEL):
            script_location: Path = working_directory or WORKING_DIR
            if not change_working_directory(target_dir=script_location):
                return 1

            # The orchestrator locates packaged styles, with a source-checkout fallback.
            styler = TUFLOWResultsStyler(user_qml_overrides=user_qml_overrides)
            logger.info("Default styles directory: {}", styler.default_styles_path)
            result = styler.apply_styles()
            return int(bool(result.failures))

    except Exception:  # noqa: BLE001 - The CLI reports unexpected setup or workflow failures with a nonzero exit.
        logger.exception("TUFLOW result styling failed.")
        return 1


def _parse_cli_arguments() -> CommonWrapperOptions:
    """Parse common execution overrides for the styling wrapper."""
    parser = argparse.ArgumentParser(
        description="Write adjacent QGIS styles for matching TUFLOW results.",
        epilog="GeoPackage layer styling is handled by QGIS. Exit code 1 indicates a styling failure.",
    )
    add_execution_cli_arguments(parser=parser)
    return parse_common_cli_arguments(args=parser.parse_args())


if __name__ == "__main__":
    common_options: CommonWrapperOptions = _parse_cli_arguments()
    result: int = main(
        console_log_level=common_options.console_log_level,
        working_directory=common_options.working_directory,
    )
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/gis_processing/apply_qgis_styles_to_results.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        leading_blank_line=True,
    )
    if PAUSE_ON_FINISH and not common_options.no_pause:
        pause_console()
    raise SystemExit(result)
