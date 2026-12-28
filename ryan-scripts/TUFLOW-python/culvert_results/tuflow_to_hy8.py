"""Wrapper Script: TUFLOW Culverts to HY-8.

Converts TUFLOW culvert maximums exports into an HY-8 project file.

Export unblocked circular and rectangular crossings in SI units. Inspect
crossing notes for assumptions before using the screening model. An existing
project is preserved. Example from a folder containing the copied wrapper:

    python tuflow_to_hy8.py -i Maximums.csv -o review.hy8 --no-pause
"""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

import pandas as pd
from loguru import logger
from run_hy8 import Hy8FileWriter, Hy8Project, UnitSystem

WRAPPER_VERSION = "2026-12-27.1"

CONSOLE_LOG_LEVEL = "INFO"
WORKING_DIR: Path = Path(__file__).absolute().parent
DISPLAY_UNITS: UnitSystem | None = None  # None uses SI display; ENGLISH does not change SI input values.

from ryan_library.functions.hy8 import Hy8CulvertOptions, maximums_dataframe_to_project
from ryan_library.functions.loguru_helpers import configure_serial_logging
from ryan_library.functions.wrapper_utils import (
    CommonWrapperOptions,
    add_common_cli_arguments,
    change_working_directory,
    parse_common_cli_arguments,
    pause_console,
    print_wrapper_banner,
)


def main(
    input_csv: Path,
    output_hy8: Path,
    project_title: str,
    *,
    display_units: UnitSystem | None = None,
    console_log_level: str | None = None,
    working_directory: Path | None = None,
) -> int:
    """Main entry point for converting TUFLOW culverts to HY-8.

    Args:
        input_csv: Path to the TUFLOW culvert maximums CSV export.
        output_hy8: Path to write the .hy8 project file.
        project_title: The title of the HY-8 project.
        display_units: Optional HY-8 display setting; TUFLOW values remain SI.
        console_log_level: Overrides the CONSOLE_LOG_LEVEL constant.
        working_directory: Overrides the default WORKING_DIR.
    """
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/culvert_results/tuflow_to_hy8.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
    )
    script_directory: Path = working_directory or WORKING_DIR

    if not change_working_directory(target_dir=script_directory):
        return 1

    effective_console_log_level: str = console_log_level or CONSOLE_LOG_LEVEL

    configure_serial_logging(
        console_log_level=effective_console_log_level,
        log_file=str(output_hy8.with_suffix(".log")),
    )

    try:
        logger.info("Reading TUFLOW culvert maximums from {}...", input_csv)
        with input_csv.open(encoding="utf-8-sig", newline="") as stream:
            header = next(csv.reader(stream))
            if len(set(header)) != len(header):
                msg = "Duplicate Maximums CSV column names"
                raise ValueError(msg)
            stream.seek(0)
            df = pd.read_csv(stream, dtype=str, keep_default_na=False)
        logger.warning("Screening export. Review the assumed roadway, material, inlet and losses in crossing notes.")

        logger.info("Converting DataFrame to HY-8 project...")
        hy8_project: Hy8Project = maximums_dataframe_to_project(
            maximums=df,
            project_title=project_title,
            options=Hy8CulvertOptions(display_units=display_units),
        )

        logger.info("Saving HY-8 project to {}...", output_hy8)
        written_path: Path = Hy8FileWriter(hy8_project).write(output_hy8, overwrite=False)
        logger.success("Successfully generated {}", written_path)

    except Exception:
        logger.exception("Failed to convert TUFLOW culverts to HY-8.")
        return 1

    return 0


def _parse_cli_arguments() -> tuple[argparse.Namespace, CommonWrapperOptions]:
    parser = argparse.ArgumentParser(description="Convert TUFLOW culvert maximums into an HY-8 project.")

    parser.add_argument(
        "-i",
        "--input-csv",
        type=Path,
        required=True,
        help="Path to the TUFLOW culvert maximums CSV.",
    )
    parser.add_argument(
        "-o",
        "--output-hy8",
        type=Path,
        required=True,
        help="New .hy8 project path. Existing files are refused.",
    )
    parser.add_argument(
        "-t",
        "--title",
        type=str,
        default="TUFLOW Culverts Export",
        help="Title of the HY-8 project.",
    )

    parser.add_argument(
        "--display-units",
        type=UnitSystem.from_label,
        default=DISPLAY_UNITS,
        metavar="SI|EN",
        help="HY-8 display units only (default: SI). Maximums values remain SI.",
    )

    add_common_cli_arguments(parser=parser)
    args: argparse.Namespace = parser.parse_args()
    return args, parse_common_cli_arguments(args=args)


if __name__ == "__main__":
    args, common_options = _parse_cli_arguments()
    result: int = main(
        input_csv=args.input_csv,
        output_hy8=args.output_hy8,
        project_title=args.title,
        display_units=args.display_units,
        console_log_level=common_options.console_log_level,
        working_directory=common_options.working_directory,
    )
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/culvert_results/tuflow_to_hy8.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        leading_blank_line=True,
    )
    if not common_options.no_pause:
        pause_console()
    raise SystemExit(result)
