# ryan-scripts\TUFLOW-python\po_and_timeseries\check_po_timeseries_peaks.py
"""Wrapper Script: Peak checks for TUFLOW PO CSV files.

This wrapper exposes hard-coded defaults for quick edits while delegating the heavy
lifting to ``ryan_library.orchestrators.tuflow.peak_check_po_csvs``.
"""

import os
from pathlib import Path
from typing import Literal

WRAPPER_VERSION = "2026-12-22.2"
PAUSE_ON_FINISH = True
DRY_RUN = False
JSON_SUMMARY = False

CONSOLE_LOG_LEVEL = "INFO"
USE_LIVE_DASHBOARD = True
LIVE_REFRESH_PER_SECOND = 2.0
LIVE_MAX_ROWS = 10
WORKING_DIR: Path = Path(__file__).absolute().parent
# Optional explicit folder roots to scan. If left empty, the wrapper scans WORKING_DIR recursively.
PATHS_TO_PROCESS: list[Path] = []
CSV_GLOB: str = "**/*_PO.csv"

# Datatype filter (include-list). Default: only 'Flow'.
DATATYPE_INCLUDE: list[str] = ["Flow"]
DATATYPE_CASE_SENSITIVE: bool = False

# Location filter (exact include-list). Empty => no include filter.
LOCATION_INCLUDE: list[str] = []  # e.g. ["PO-009", "PO-010", "PO-011"]
LOCATION_EXCLUDE: list[str] = []
LOCATION_CASE_SENSITIVE: bool = False
# Every selected PO CSV must contain each name after filtering. Empty disables this check.
REQUIRED_PO_LOCATIONS: list[str] = []

# Warning thresholds (hours from end)
WARN_2HOURS: float = 2.0
WARN_1HOUR: float = 1.0

# Treat deviations <= this as "flat"
FLAT_TOL: float = 1e-6

# Multiprocessing
n: int | None = os.cpu_count()
MAX_WORKERS: int | None = (max(n - 1, 1)) if n is not None else None
CHUNKSIZE: int = 1

EXPORT_MODE: Literal["excel", "parquet", "both"] = "excel"

import argparse

from loguru import logger

from ryan_library.functions.tuflow.report_cli import (
    QAOverrides,
    add_preview_arguments,
    input_roots,
    run_qa_preview_or_summary,
)
from ryan_library.functions.tuflow.tuflow_common import CombinationRun
from ryan_library.functions.wrapper_utils import (
    CommonWrapperOptions,
    add_common_cli_arguments,
    add_export_mode_cli_argument,
    change_working_directory,
    parse_common_cli_arguments,
    pause_console,
    print_wrapper_banner,
)
from ryan_library.orchestrators.tuflow.peak_check_po_csvs import check_po_timeseries_peaks

main_processing = check_po_timeseries_peaks


def main(
    *,
    console_log_level: str | None = None,
    include_data_types: tuple[str, ...] | None = None,
    locations_to_include: tuple[str, ...] | None = None,
    required_po_locations: tuple[str, ...] | None = None,
    export_mode: Literal["excel", "parquet", "both"] | None = None,
    paths_to_process: tuple[Path, ...] | None = None,
    working_directory: Path | None = None,
    use_live_dashboard: bool | None = None,
    live_refresh_per_second: float | None = None,
    live_max_rows: int | None = None,
    dry_run: bool | None = None,
    json_summary: bool | None = None,
) -> int:
    """Run peak checks on PO CSVs using wrapper defaults and optional CLI overrides.

    Args:
        console_log_level: Overrides CONSOLE_LOG_LEVEL.
        include_data_types: Overrides DATATYPE_INCLUDE.
        locations_to_include: Overrides LOCATION_INCLUDE.
        required_po_locations: Overrides REQUIRED_PO_LOCATIONS independently of selection.
        export_mode: Overrides EXPORT_MODE.
        paths_to_process: Explicit folder roots to scan for result files.
        working_directory: Overrides WORKING_DIR.
    """
    preview = DRY_RUN if dry_run is None else dry_run
    as_json = JSON_SUMMARY if json_summary is None else json_summary
    if not as_json:
        print_wrapper_banner(
            wrapper_source="TUFLOW-python/po_and_timeseries/check_po_timeseries_peaks.py",
            wrapper_file=Path(__file__),
            wrapper_version=WRAPPER_VERSION,
        )

    script_directory: Path = (
        Path(working_directory if working_directory is not None else WORKING_DIR).expanduser().absolute()
    )
    configured_paths = paths_to_process if paths_to_process is not None else (PATHS_TO_PROCESS or (script_directory,))
    effective_paths_to_process = input_roots(script_directory, configured_paths)
    if not (preview or as_json) and not change_working_directory(target_dir=script_directory):
        return 1

    effective_console_log_level: str = CONSOLE_LOG_LEVEL if console_log_level is None else console_log_level
    effective_use_live_dashboard: bool = USE_LIVE_DASHBOARD if use_live_dashboard is None else use_live_dashboard
    effective_live_refresh_per_second: float = (
        LIVE_REFRESH_PER_SECOND if live_refresh_per_second is None else live_refresh_per_second
    )
    effective_live_max_rows: int = LIVE_MAX_ROWS if live_max_rows is None else live_max_rows
    effective_data_types: tuple[str, ...] = tuple(
        DATATYPE_INCLUDE if include_data_types is None else include_data_types
    )
    effective_locations: tuple[str, ...] = tuple(
        LOCATION_INCLUDE if locations_to_include is None else locations_to_include
    )
    effective_export_mode: Literal["excel", "parquet", "both"] = export_mode or EXPORT_MODE

    def run(details: CombinationRun | None = None) -> bool:
        extra: QAOverrides = {"dry_run": preview, "run_details": details} if details is not None else {}
        return check_po_timeseries_peaks(
            paths_to_process=effective_paths_to_process,
            csv_glob=CSV_GLOB,
            datatype_include=effective_data_types,
            datatype_case_sensitive=DATATYPE_CASE_SENSITIVE,
            location_include=effective_locations,
            location_exclude=tuple(LOCATION_EXCLUDE),
            location_case_sensitive=LOCATION_CASE_SENSITIVE,
            required_po_locations=REQUIRED_PO_LOCATIONS if required_po_locations is None else required_po_locations,
            warn_2hours=WARN_2HOURS,
            warn_1hour=WARN_1HOUR,
            flat_tol=FLAT_TOL,
            max_workers=MAX_WORKERS,
            chunksize=CHUNKSIZE,
            console_log_level=effective_console_log_level,
            export_mode=effective_export_mode,
            use_live_dashboard=effective_use_live_dashboard and not as_json and not preview,
            live_refresh_per_second=effective_live_refresh_per_second,
            live_max_rows=effective_live_max_rows,
            **extra,
        )

    if preview or as_json:
        return run_qa_preview_or_summary(
            run,
            working_directory=script_directory,
            input_roots=effective_paths_to_process,
            workflow="TUFLOW-python/po_and_timeseries/check_po_timeseries_peaks.py",
            wrapper_version=WRAPPER_VERSION,
            dry_run=preview,
            json_summary=as_json,
        )
    try:
        outcome = run()
    except Exception:  # noqa: BLE001 - wrapper boundary turns any failure into nonzero exit
        logger.exception("TUFLOW PO peak-check wrapper failed.")
        return 1

    return 1 if outcome is False else 0


def _parse_cli_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Check PO timeseries peak timing. "
            "Command-line options override the hard-coded values near the top of this file."
        )
    )
    add_common_cli_arguments(parser=parser)
    add_export_mode_cli_argument(parser=parser)
    add_preview_arguments(parser)
    parser.add_argument(
        "--required-po-locations",
        nargs="+",
        metavar="NAME",
        help="Require these locations in each selected PO CSV after filtering. An absent location fails the check.",
    )
    parser.add_argument(
        "--paths-to-process",
        nargs="+",
        type=Path,
        metavar="PATH",
        help="Input directory roots relative to the working directory.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args: argparse.Namespace = _parse_cli_arguments()
    common_options: CommonWrapperOptions = parse_common_cli_arguments(args=args)
    result: int = main(
        console_log_level=common_options.console_log_level,
        include_data_types=common_options.data_types,
        locations_to_include=common_options.locations_to_include,
        required_po_locations=tuple(args.required_po_locations) if args.required_po_locations is not None else None,
        export_mode=args.export_mode,
        paths_to_process=tuple(args.paths_to_process) if args.paths_to_process is not None else None,
        working_directory=common_options.working_directory,
        use_live_dashboard=common_options.use_live_dashboard,
        live_refresh_per_second=common_options.live_refresh_per_second,
        live_max_rows=common_options.live_max_rows,
        dry_run=args.dry_run,
        json_summary=args.json,
    )
    as_json = JSON_SUMMARY if args.json is None else args.json
    preview = DRY_RUN if args.dry_run is None else args.dry_run
    if not as_json:
        print_wrapper_banner(
            wrapper_source="TUFLOW-python/po_and_timeseries/check_po_timeseries_peaks.py",
            wrapper_file=Path(__file__),
            wrapper_version=WRAPPER_VERSION,
            leading_blank_line=True,
        )
        should_pause = PAUSE_ON_FINISH if common_options.pause_on_finish is None else common_options.pause_on_finish
        if should_pause and not preview:
            pause_console()
    raise SystemExit(result)
