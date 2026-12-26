"""Build temporal-pattern medians and duration maxima with native raster operations.

Edit the wrapper constants for the working directory, input glob, expected
temporal patterns, scenarios, result types, output folder, and dashboard
settings. Start with
``python run_asc_to_asc_median_then_maximum.py --dry-run`` to inspect discovered
groups without creating rasters; use ``--help`` for worker and strictness options.

The workflow completes all per-duration medians before calculating maxima
across durations. The default ``upper_middle`` selects the sixth value in
ascending order at a cell with ten contributing temporal patterns. Choose
``params.MIDDLE.LOWER_MIDDLE``, ``"lower_middle"`` or
``--median-rank lower_middle`` to select the fifth value. An odd population has
one centre for either setting. Each value comes from one input raster.
Lower-middle products use separate folders and names containing
``TPMedianLower`` so both median ranks can be retained.

Set ``STATISTIC``, ``REPRESENTATIVE`` or ``CRITICAL_RANKING`` to customise
the preset. For example, ``--statistic median --representative upper_middle
--critical-ranking statistic`` writes the arithmetic median per duration and
selects the upper-middle input for provenance. It takes the highest median
across durations. Ranking by ``representative`` takes the highest selected value
and writes that value to the final raster. Explicit selections use a folder
named for the three settings and provide a per-duration representative value
raster when a representative is selected. ``--representative none`` disables
representative values and source outputs and requires statistic ranking.

Input globs may contain wildcards, but output naming templates must render
concrete filenames and must not rediscover generated outputs.

Source rasters and CSV legends with per-source ``cell_count`` are enabled
by default for both stages. Set ``WRITE_SOURCE_RASTERS = False`` or use
``--no-source`` to disable them. Final legend IDs link directly to the
original temporal-pattern rasters. Use ``--style-source`` to create new adjacent
QGIS QML files with one colour and legend entry per duration. Existing styles
are refused; styling is disabled by default and requires source output.

For ``d_HR_Max`` and ``V_Max``, NoData contributes zero where some
other input has a valid cell; all-NoData locations remain NoData in both
stages. For elevation results ``h_Max`` and ``h_HR_Max``, NoData is
excluded from the statistic.

Incomplete TP bins normally withhold their affected final maximum. Set
``ALLOW_INCOMPLETE_TP_BINS = True`` or use ``--allow-incomplete-tp-bins`` to
proceed using available non-empty rasters, with missing-TP warnings. Missing
files are not zero-valued contributors. This override cannot be combined with
``STRICT_INCOMPLETE_GROUPS`` / ``--strict``.
"""

from pathlib import Path

from ryan_library.functions import ensemble_settings as params

WRAPPER_VERSION = "2026-12-26.1"

WORKING_DIR: Path = Path(__file__).absolute().parent
OUTPUT_DIRECTORY_NAME = "ensemble_statistics"
INPUT_GLOB = "*.tif"
EXPECTED_TPS: list[int] = list(range(1, 11))
SCENARIOS: list[str] = ["EXG", "DEV"]
RESULT_TYPES: list[str] = ["d_HR_Max", "h_HR_Max", "V_Max"]
MEDIAN_RANK: params.MedianRank = params.MIDDLE.UPPER_MIDDLE  # Sixth of ten ascending cell values.
# None inherits the preset. Use params.REP.NONE to disable representative selection.
# Calculate a value at each cell across the contributing TPs for one duration.
STATISTIC: params.Statistic | None = None
# Identify the contributing source cell. "none" suppresses representative values and IDs.
REPRESENTATIVE: params.Representative | None = None
# Write the maximum calculated or representative value across durations at each cell.
CRITICAL_RANKING: params.CriticalRanking | None = None
WORKERS: int | None = None
# Memory settings use MiB. None selects 75% of available RAM and shares CPU threads.
GDAL_CACHE_MB = 128
CHUNK_MEMORY_MB = 256
TOTAL_MEMORY_BUDGET_MB: int | None = None
GDAL_THREADS: int | None = None
VSI_CACHE_MB = 0
REPORT_PHASE_TIMINGS = True
DRY_RUN = False
STRICT_INCOMPLETE_GROUPS = False
# Opt in to statistics from fewer TPs; outputs will not represent the full ensemble.
ALLOW_INCOMPLETE_TP_BINS = False
# Opt in to lossless north-up output for matching grids with differing row directions.
NORMALIZE_RASTER_ROW_DIRECTION = False
WRITE_SOURCE_RASTERS = True
STYLE_SOURCE_RASTERS = False
SOURCE_STYLE_RANDOM_SEED = 21304
USE_LIVE_DASHBOARD = True
LIVE_REFRESH_PER_SECOND = 2.0
LIVE_MAX_ROWS = 10
LIVE_USE_ALTERNATE_SCREEN = False

import argparse
from dataclasses import dataclass

from ryan_library.functions.wrapper_utils import (
    CommonWrapperOptions,
    add_common_cli_arguments,
    change_working_directory,
    parse_common_cli_arguments,
    pause_console,
    print_wrapper_banner,
)
from ryan_library.orchestrators.tuflow.asc2asc_stat_then_max_by_search import run_stat_then_max_workflow


@dataclass(slots=True, frozen=True)
class CliOptions:
    common: CommonWrapperOptions
    median_rank: params.MedianRank | None
    statistic: params.Statistic | None
    representative: params.Representative | None
    critical_ranking: params.CriticalRanking | None
    workers: int | None
    dry_run: bool | None
    strict: bool | None
    allow_incomplete_tp_bins: bool | None
    normalize_raster_row_direction: bool | None
    write_source: bool | None
    cache_mb: int | None
    chunk_mb: int | None
    memory_budget_mb: int | None
    gdal_threads: int | None
    vsi_cache_mb: int | None
    report_phases: bool | None
    style_source: bool | None
    style_seed: int | None


def main(
    *,
    working_directory: Path | None = None,
    median_rank: params.MedianRank | None = None,
    statistic: params.Statistic | None = None,
    representative: params.Representative | None = None,
    critical_ranking: params.CriticalRanking | None = None,
    workers: int | None = None,
    dry_run: bool | None = None,
    strict: bool | None = None,
    allow_incomplete_tp_bins: bool | None = None,
    normalize_raster_row_direction: bool | None = None,
    write_source: bool | None = None,
    cache_mb: int | None = None,
    chunk_mb: int | None = None,
    memory_budget_mb: int | None = None,
    gdal_threads: int | None = None,
    vsi_cache_mb: int | None = None,
    report_phases: bool | None = None,
    style_source: bool | None = None,
    style_seed: int | None = None,
    use_live_dashboard: bool | None = None,
    live_refresh_per_second: float | None = None,
    live_max_rows: int | None = None,
    live_use_alternate_screen: bool | None = None,
) -> int:
    """Resolve wrapper settings and run the median-then-maximum orchestrator."""
    try:
        rank = params.MIDDLE(MEDIAN_RANK if median_rank is None else median_rank)
    except ValueError as error:
        print(f"ERROR: median rank: {error}")
        return 1
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/raster_processing/run_asc_to_asc_median_then_maximum.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
    )
    search_root: Path = (working_directory or WORKING_DIR).absolute()
    if not change_working_directory(target_dir=search_root):
        return 1

    exit_code: int = run_stat_then_max_workflow(
        first_stage_statistic="median_lower" if rank is params.MIDDLE.LOWER_MIDDLE else "median",
        search_root=search_root,
        output_root=search_root / OUTPUT_DIRECTORY_NAME,
        input_glob=INPUT_GLOB,
        expected_tps=frozenset(EXPECTED_TPS),
        scenarios=tuple(SCENARIOS),
        result_types=tuple(RESULT_TYPES),
        statistic=STATISTIC if statistic is None else statistic,
        representative=REPRESENTATIVE if representative is None else representative,
        critical_ranking=CRITICAL_RANKING if critical_ranking is None else critical_ranking,
        workers=workers if workers is not None else WORKERS,
        dry_run=DRY_RUN if dry_run is None else dry_run,
        strict=STRICT_INCOMPLETE_GROUPS if strict is None else strict,
        allow_incomplete_tp_bins=(
            ALLOW_INCOMPLETE_TP_BINS if allow_incomplete_tp_bins is None else allow_incomplete_tp_bins
        ),
        normalize_raster_row_direction=(
            NORMALIZE_RASTER_ROW_DIRECTION if normalize_raster_row_direction is None else normalize_raster_row_direction
        ),
        write_source=WRITE_SOURCE_RASTERS if write_source is None else write_source,
        cache_mb=GDAL_CACHE_MB if cache_mb is None else cache_mb,
        chunk_mb=CHUNK_MEMORY_MB if chunk_mb is None else chunk_mb,
        memory_budget_mb=TOTAL_MEMORY_BUDGET_MB if memory_budget_mb is None else memory_budget_mb,
        gdal_threads=GDAL_THREADS if gdal_threads is None else gdal_threads,
        vsi_cache_mb=VSI_CACHE_MB if vsi_cache_mb is None else vsi_cache_mb,
        report_phases=REPORT_PHASE_TIMINGS if report_phases is None else report_phases,
        style_source=STYLE_SOURCE_RASTERS if style_source is None else style_source,
        style_seed=SOURCE_STYLE_RANDOM_SEED if style_seed is None else style_seed,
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
        description="Create TP statistics and duration maxima from a median preset. CLI options override wrapper defaults."
    )
    add_common_cli_arguments(parser=parser)
    parser.add_argument("--median-rank", type=params.MIDDLE, choices=list(params.MIDDLE), help=params.MIDDLE_HELP)
    params.add_selection_arguments(parser)
    parser.add_argument("--workers", type=int, help="Parallel native raster processes.")
    parser.add_argument("--cache-mb", type=int, help="Decoded GDAL cache per worker, in MiB (default 128).")
    parser.add_argument(
        "--chunk-mb", type=int, help="NumPy chunk working-memory target per worker, in MiB (default 256)."
    )
    parser.add_argument(
        "--memory-budget-mb",
        type=int,
        help="Total raster-worker memory budget in MiB; automatic default is 75%% of available RAM.",
    )
    parser.add_argument(
        "--gdal-threads", type=int, help="GDAL threads per worker; default shares logical CPUs across active workers."
    )
    parser.add_argument("--vsi-cache-mb", type=int, help="Additional raw-file cache per input, in MiB (default 0).")
    phase_group = parser.add_mutually_exclusive_group()
    phase_group.add_argument(
        "--report-phases",
        dest="report_phases",
        action="store_true",
        default=None,
        help="Report per-job and stage timings, including final close/flush (default).",
    )
    phase_group.add_argument("--no-report-phases", dest="report_phases", action="store_false")
    parser.add_argument(
        "--dry-run",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Validate groups without creating rasters.",
    )
    strict_group = parser.add_mutually_exclusive_group()
    strict_group.add_argument("--strict", dest="strict", action="store_true", default=None)
    strict_group.add_argument("--no-strict", dest="strict", action="store_false")
    parser.add_argument(
        "--allow-incomplete-tp-bins",
        action=argparse.BooleanOptionalAction,
        default=None,
        help=(
            "Use available non-empty TPs in incomplete bins and create duration maxima with warnings "
            "(default off; incompatible with --strict)."
        ),
    )
    parser.add_argument(
        "--normalize-raster-row-direction",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Read compatible south-up rasters as north-up, reversing data and masks without resampling (default off).",
    )
    source_group = parser.add_mutually_exclusive_group()
    source_group.add_argument(
        "--source",
        dest="write_source",
        action="store_true",
        default=None,
        help="Write source rasters and CSV legends with per-source cell counts (default).",
    )
    source_group.add_argument(
        "--no-source",
        dest="write_source",
        action="store_false",
        default=None,
        help="Disable source rasters and CSV legends.",
    )
    parser.add_argument(
        "--style-source",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Write new adjacent QGIS styles grouped by storm duration; requires source output.",
    )
    parser.add_argument("--style-seed", type=int, default=None, help="Seed for repeatable duration colours.")
    args: argparse.Namespace = parser.parse_args()
    return CliOptions(
        common=parse_common_cli_arguments(args=args),
        median_rank=args.median_rank,
        statistic=args.statistic,
        representative=args.representative,
        critical_ranking=args.critical_ranking,
        workers=args.workers,
        dry_run=args.dry_run,
        strict=args.strict,
        allow_incomplete_tp_bins=args.allow_incomplete_tp_bins,
        normalize_raster_row_direction=args.normalize_raster_row_direction,
        write_source=args.write_source,
        cache_mb=args.cache_mb,
        chunk_mb=args.chunk_mb,
        memory_budget_mb=args.memory_budget_mb,
        gdal_threads=args.gdal_threads,
        vsi_cache_mb=args.vsi_cache_mb,
        report_phases=args.report_phases,
        style_source=args.style_source,
        style_seed=args.style_seed,
    )


if __name__ == "__main__":
    cli_options: CliOptions = _parse_cli_arguments()
    result: int = main(
        working_directory=cli_options.common.working_directory,
        median_rank=cli_options.median_rank,
        statistic=cli_options.statistic,
        representative=cli_options.representative,
        critical_ranking=cli_options.critical_ranking,
        workers=cli_options.workers,
        dry_run=cli_options.dry_run,
        strict=cli_options.strict,
        allow_incomplete_tp_bins=cli_options.allow_incomplete_tp_bins,
        normalize_raster_row_direction=cli_options.normalize_raster_row_direction,
        write_source=cli_options.write_source,
        cache_mb=cli_options.cache_mb,
        chunk_mb=cli_options.chunk_mb,
        memory_budget_mb=cli_options.memory_budget_mb,
        gdal_threads=cli_options.gdal_threads,
        vsi_cache_mb=cli_options.vsi_cache_mb,
        report_phases=cli_options.report_phases,
        style_source=cli_options.style_source,
        style_seed=cli_options.style_seed,
        use_live_dashboard=cli_options.common.use_live_dashboard,
        live_refresh_per_second=cli_options.common.live_refresh_per_second,
        live_max_rows=cli_options.common.live_max_rows,
    )
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/raster_processing/run_asc_to_asc_median_then_maximum.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        leading_blank_line=True,
    )
    if not cli_options.common.no_pause:
        pause_console()
    raise SystemExit(result)
