"""Mutable wrapper for configurable native raster maximum searches.

Edit the constants below or use command-line arguments to override runtime settings.
The input glob determines what each job aggregates; it need not vary by duration.
Optional source rasters and CSV legends identify which input supplied each
maximum output cell.
"""

from pathlib import Path
from typing import Literal

WRAPPER_VERSION = "2026-12-21.1"

WORKING_DIR: Path = Path(__file__).absolute().parent
OUTPUT_ROOT: Path | None = None
NODATA_POLICY: Literal["require_all", "zero", "exclude"] = "require_all"
ALL_ORIGINAL_RUNS = False
NORMALIZE_RASTER_ROW_DIRECTION = False
DIRECT_RESULT_TYPES = ("d_Max", "h_Max", "d_HR_Max", "h_HR_Max", "V_Max")
DIRECT_INPUT_GLOB_TEMPLATE = "**/*{result_type}.tif"
DIRECT_OUTPUT_FILENAME_TEMPLATE = "all_runs_maximum_{result_type}.tif"

# Add, remove, or rename axes freely. One maximum job is created for every combination.
TEMPLATE_AXES: dict[str, list[str]] = {
    "scenario": ["EXG", "DEV"],
    "event": ["PMP"],
    "result_type": ["d_HR_Max", "h_HR_Max", "V_Max"],
}
INPUT_GLOB_TEMPLATE = "{scenario}/{event}/grids/*_{result_type}.tif"
OUTPUT_FILENAME_TEMPLATE = "site_05_mineModel_{scenario}_{event}_Max_08M_{result_type}.tif"
WORKERS: int | None = None
GDAL_CACHE_MB = 128
CHUNK_MEMORY_MB = 256
TOTAL_MEMORY_BUDGET_MB: int | None = None
GDAL_THREADS: int | None = None
VSI_CACHE_MB = 0
REPORT_PHASE_TIMINGS = True
DRY_RUN = False
WRITE_SOURCE_RASTERS = False
USE_LIVE_DASHBOARD = True
LIVE_REFRESH_PER_SECOND = 2.0
LIVE_MAX_ROWS = 10
LIVE_USE_ALTERNATE_SCREEN = False

import argparse
from dataclasses import dataclass

from ryan_library.functions.tuflow.asc_to_asc_raster_operations import NodataPolicy
from ryan_library.functions.wrapper_utils import (
    CommonWrapperOptions,
    add_common_cli_arguments,
    change_working_directory,
    parse_common_cli_arguments,
    pause_console,
    print_wrapper_banner,
)
from ryan_library.orchestrators.tuflow.asc2asc_max_by_search import MaxSearch, build_max_searches, run_max_workflow


@dataclass(slots=True, frozen=True)
class CliOptions:
    """Wrapper-specific CLI values alongside shared wrapper options."""

    common: CommonWrapperOptions
    input_root: Path | None
    output_root: Path | None
    nodata_policy: NodataPolicy | None
    all_original_runs: bool | None
    normalize_raster_row_direction: bool | None
    cache_mb: int | None
    chunk_mb: int | None
    memory_budget_mb: int | None
    gdal_threads: int | None
    vsi_cache_mb: int | None
    report_phases: bool | None
    workers: int | None
    dry_run: bool | None
    write_source: bool | None


def main(
    *,
    working_directory: Path | None = None,
    input_root: Path | None = None,
    output_root: Path | None = None,
    nodata_policy: NodataPolicy | None = None,
    all_original_runs: bool | None = None,
    normalize_raster_row_direction: bool | None = None,
    cache_mb: int | None = None,
    chunk_mb: int | None = None,
    memory_budget_mb: int | None = None,
    gdal_threads: int | None = None,
    vsi_cache_mb: int | None = None,
    report_phases: bool | None = None,
    workers: int | None = None,
    dry_run: bool | None = None,
    write_source: bool | None = None,
    use_live_dashboard: bool | None = None,
    live_refresh_per_second: float | None = None,
    live_max_rows: int | None = None,
    live_use_alternate_screen: bool | None = None,
) -> int:
    """Resolve wrapper settings and run the maximum-search orchestrator."""
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/raster_processing/run_asc_to_asc_maximum_searches.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
    )
    if input_root is not None and working_directory is not None:
        print("ERROR: choose either --input-root or --working-directory")
        return 1
    search_root = (input_root or working_directory or WORKING_DIR).absolute()
    selected_output = output_root if output_root is not None else OUTPUT_ROOT
    destination = selected_output.absolute() if selected_output is not None else None
    direct = ALL_ORIGINAL_RUNS if all_original_runs is None else all_original_runs
    if direct and destination is None:
        print("ERROR: original-run maximums require an explicit separate output root")
        return 1
    if not change_working_directory(target_dir=search_root):
        return 1

    try:
        searches: tuple[MaxSearch, ...] = build_max_searches(
            input_glob_template=DIRECT_INPUT_GLOB_TEMPLATE if direct else INPUT_GLOB_TEMPLATE,
            output_filename_template=DIRECT_OUTPUT_FILENAME_TEMPLATE if direct else OUTPUT_FILENAME_TEMPLATE,
            template_axes={"result_type": DIRECT_RESULT_TYPES} if direct else TEMPLATE_AXES,
            original_runs_only=direct,
        )
    except ValueError as error:
        print(f"ERROR: {error}")
        return 1
    exit_code: int = run_max_workflow(
        search_root=search_root,
        searches=searches,
        output_root=destination,
        nodata_policy=NODATA_POLICY if nodata_policy is None else nodata_policy,
        normalize_raster_row_direction=(
            NORMALIZE_RASTER_ROW_DIRECTION if normalize_raster_row_direction is None else normalize_raster_row_direction
        ),
        cache_mb=GDAL_CACHE_MB if cache_mb is None else cache_mb,
        chunk_mb=CHUNK_MEMORY_MB if chunk_mb is None else chunk_mb,
        memory_budget_mb=TOTAL_MEMORY_BUDGET_MB if memory_budget_mb is None else memory_budget_mb,
        gdal_threads=GDAL_THREADS if gdal_threads is None else gdal_threads,
        vsi_cache_mb=VSI_CACHE_MB if vsi_cache_mb is None else vsi_cache_mb,
        report_phases=REPORT_PHASE_TIMINGS if report_phases is None else report_phases,
        workers=workers if workers is not None else WORKERS,
        dry_run=DRY_RUN if dry_run is None else dry_run,
        write_source=WRITE_SOURCE_RASTERS if write_source is None else write_source,
        use_live_dashboard=USE_LIVE_DASHBOARD if use_live_dashboard is None else use_live_dashboard,
        live_refresh_per_second=(
            LIVE_REFRESH_PER_SECOND if live_refresh_per_second is None else live_refresh_per_second
        ),
        live_max_rows=LIVE_MAX_ROWS if live_max_rows is None else live_max_rows,
        live_use_alternate_screen=(
            LIVE_USE_ALTERNATE_SCREEN if live_use_alternate_screen is None else live_use_alternate_screen
        ),
    )
    return exit_code


def _parse_cli_arguments() -> CliOptions:
    parser = argparse.ArgumentParser(
        description="Create maximum rasters from configurable searches. CLI options override wrapper defaults."
    )
    add_common_cli_arguments(parser=parser)
    parser.add_argument("--workers", type=int, help="Parallel native raster processes.")
    parser.add_argument("--input-root", type=Path, help="Input search directory; alternative to --working-directory.")
    parser.add_argument("--output-root", type=Path, help="Separate destination directory.")
    parser.add_argument("--nodata-policy", choices=("require_all", "zero", "exclude"))
    parser.add_argument("--all-original-runs", action=argparse.BooleanOptionalAction, default=None)
    parser.add_argument("--normalize-raster-row-direction", action=argparse.BooleanOptionalAction, default=None)
    parser.add_argument("--cache-mb", type=int)
    parser.add_argument("--chunk-mb", type=int)
    parser.add_argument("--memory-budget-mb", type=int)
    parser.add_argument("--gdal-threads", type=int)
    parser.add_argument("--vsi-cache-mb", type=int)
    parser.add_argument("--report-phases", action=argparse.BooleanOptionalAction, default=None)
    parser.add_argument(
        "--dry-run",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Report resolved jobs without creating rasters.",
    )
    source_group = parser.add_mutually_exclusive_group()
    source_group.add_argument(
        "--source",
        dest="write_source",
        action="store_true",
        default=None,
        help="Write source rasters and CSV legends with per-source cell counts.",
    )
    source_group.add_argument(
        "--no-source",
        dest="write_source",
        action="store_false",
        help="Disable source rasters and CSV legends (default).",
    )
    args: argparse.Namespace = parser.parse_args()
    return CliOptions(
        common=parse_common_cli_arguments(args=args),
        input_root=args.input_root,
        output_root=args.output_root,
        nodata_policy=args.nodata_policy,
        all_original_runs=args.all_original_runs,
        normalize_raster_row_direction=args.normalize_raster_row_direction,
        cache_mb=args.cache_mb,
        chunk_mb=args.chunk_mb,
        memory_budget_mb=args.memory_budget_mb,
        gdal_threads=args.gdal_threads,
        vsi_cache_mb=args.vsi_cache_mb,
        report_phases=args.report_phases,
        workers=args.workers,
        dry_run=args.dry_run,
        write_source=args.write_source,
    )


if __name__ == "__main__":
    cli_options: CliOptions = _parse_cli_arguments()
    result: int = main(
        working_directory=cli_options.common.working_directory,
        input_root=cli_options.input_root,
        output_root=cli_options.output_root,
        nodata_policy=cli_options.nodata_policy,
        all_original_runs=cli_options.all_original_runs,
        normalize_raster_row_direction=cli_options.normalize_raster_row_direction,
        cache_mb=cli_options.cache_mb,
        chunk_mb=cli_options.chunk_mb,
        memory_budget_mb=cli_options.memory_budget_mb,
        gdal_threads=cli_options.gdal_threads,
        vsi_cache_mb=cli_options.vsi_cache_mb,
        report_phases=cli_options.report_phases,
        workers=cli_options.workers,
        dry_run=cli_options.dry_run,
        write_source=cli_options.write_source,
        use_live_dashboard=cli_options.common.use_live_dashboard,
        live_refresh_per_second=cli_options.common.live_refresh_per_second,
        live_max_rows=cli_options.common.live_max_rows,
    )
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/raster_processing/run_asc_to_asc_maximum_searches.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        leading_blank_line=True,
    )
    if not cli_options.common.no_pause:
        pause_console()
    raise SystemExit(result)
