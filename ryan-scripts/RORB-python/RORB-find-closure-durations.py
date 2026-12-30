r"""Calculate flow-threshold exceedance durations from RORB batch results.

The wrapper recursively discovers RORB ``batch.out`` files below each input
path, reads their referenced hydrographs, and calculates how long each location
exceeds each configured flow threshold. The working directory receives a
timestamped detailed CSV, a gzip-compressed detailed Parquet file, and a
parsed ``batch.out`` CSV plus a summary ``QvsTexc`` CSV. Zero-duration results
are retained so every processed temporal pattern contributes to the summary.

Edit the defaults below for normal double-click use, or override them from a
terminal. Leave ``THRESHOLDS`` as ``None`` to use the library's broad default
range.

The default compares upper-middle closure hours across storm durations and
adopts the corresponding temporal pattern. The report can independently
calculate another statistic, adopt a temporal pattern, and rank durations by
the calculated or adopted value. Use ``--representative none`` for a statistic
without an adopted temporal pattern.

Examples::

    py -3.14 RORB-find-closure-durations.py --working-directory "D:\RORB\results"
    py -3.14 RORB-find-closure-durations.py "D:\RORB\run1" "D:\RORB\run2" --thresholds 10 25 50
    py -3.14 RORB-find-closure-durations.py --median-rank lower_middle --no-pause
"""

from pathlib import Path

from ryan_library.functions import ensemble_settings as params

WRAPPER_VERSION = "2026-12-21.2"

# Editable defaults for normal double-click or IDE execution.
WORKING_DIR: Path = Path(__file__).absolute().parent
PATHS_TO_PROCESS: list[Path] = []
THRESHOLDS: list[float] | None = None
CONSOLE_LOG_LEVEL = "INFO"
POOL_SIZE: int | None = None
# For ten usable patterns, lower_middle takes the fifth closure result in ascending order.
MEDIAN_RANK: params.MedianRank = params.MIDDLE.UPPER_MIDDLE  # Also accepts "upper_middle" or "lower_middle".
# None inherits the legacy middle rank or the default statistic ranking.
# Calculate closure hours across the TPs for each storm duration.
STATISTIC: params.Statistic | None = None
# Choose the actual TP whose closure hours to report alongside it, or "none" for no TP.
REPRESENTATIVE: params.Representative | None = None
# Pick the duration with the largest calculated or representative closure hours.
CRITICAL_RANKING: params.CriticalRanking | None = None

import argparse  # noqa: I001, RUF100

from loguru import logger

from ryan_library.functions.pandas.median_calc import closure_policy
from ryan_library.functions.wrapper_utils import (
    CommonWrapperOptions,
    add_execution_cli_arguments,
    change_working_directory,
    parse_common_cli_arguments,
    pause_console,
    print_wrapper_banner,
)
from ryan_library.orchestrators.rorb.closure_durations import run_closure_durations


def main(
    *,
    working_directory: Path | None = None,
    paths_to_process: tuple[Path, ...] | None = None,
    thresholds: tuple[float, ...] | None = None,
    console_log_level: str | None = None,
    pool_size: int | None = None,
    median_rank: params.MedianRank | None = None,
    statistic: params.Statistic | None = None,
    representative: params.Representative | None = None,
    critical_ranking: params.CriticalRanking | None = None,
) -> int:
    """Run the RORB batch hydrograph exceedance report.

    Parameters
    ----------
    working_directory : Path, optional
        Process and output directory. Defaults to WORKING_DIR.
    paths_to_process : tuple of Path, optional
        Recursive batch.out search roots, defaulting to the configured paths
        or the working directory.
    thresholds : tuple of float, optional
        Flow limits in hydrograph units, normally m³/s. The library supplies
        its range when both the override and editable setting are absent.
    console_log_level : str, optional
        Loguru console level, for example INFO.
    pool_size : int, optional
        Worker count. Automatic when unset.
    median_rank : MedianRank, optional
        Legacy middle rank when selection settings are omitted.
    statistic : Statistic, optional
        Statistic across temporal patterns for closure hours at each duration.
    representative : Representative, optional
        Rule for adopting an actual temporal pattern.
    critical_ranking : CriticalRanking, optional
        Choose the statistic or adopted value for duration ranking.

    Returns
    -------
    int
        Zero after orchestration or 1 for invalid settings or working directory.

    Notes
    -----
    See ``ryan_library.orchestrators.rorb.closure_durations.run_closure_durations``
    for the hydrograph workflow. The Parquet first-to-last span is a separate API.
    """
    print_wrapper_banner(
        wrapper_source="RORB-python/RORB-find-closure-durations.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
    )

    try:
        effective_rank = params.MIDDLE(MEDIAN_RANK if median_rank is None else median_rank)
        policy = closure_policy(
            effective_rank,
            statistic=(STATISTIC if median_rank is None and statistic is None else statistic),
            representative=(REPRESENTATIVE if median_rank is None and representative is None else representative),
            critical_ranking=CRITICAL_RANKING if critical_ranking is None else critical_ranking,
        )
    except ValueError as exc:
        logger.error("Invalid closure selection settings. {}", exc)
        return 1

    target_directory: Path = (working_directory or WORKING_DIR).absolute()
    configured_paths: tuple[Path, ...] = paths_to_process or tuple(PATHS_TO_PROCESS) or (target_directory,)
    effective_paths: tuple[Path, ...] = tuple(path.absolute() for path in configured_paths)
    if not change_working_directory(target_dir=target_directory):
        return 1

    effective_thresholds = THRESHOLDS if thresholds is None else thresholds
    run_closure_durations(
        paths=effective_paths,
        thresholds=list(effective_thresholds) if effective_thresholds is not None else None,
        log_level=console_log_level or CONSOLE_LOG_LEVEL,
        pool_size=POOL_SIZE if pool_size is None else pool_size,
        median_rank=effective_rank,
        statistic=policy.statistic,
        representative=policy.representative,
        critical_ranking=policy.critical_ranking,
    )
    return 0


def _parse_cli_arguments() -> tuple[CommonWrapperOptions, argparse.Namespace]:
    """Parse CLI overrides while retaining editable defaults for omitted values."""
    parser = argparse.ArgumentParser(
        description="Calculate threshold exceedance durations from RORB batch.out hydrographs.",
        epilog=r"""Examples:
  py -3.14 RORB-find-closure-durations.py --working-directory "D:\RORB\results"
  py -3.14 RORB-find-closure-durations.py "D:\RORB\run1" "D:\RORB\run2" --thresholds 10 25 50""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "paths",
        nargs="*",
        type=Path,
        help="Folder roots containing RORB batch.out results; default: working directory.",
    )
    add_execution_cli_arguments(parser=parser)
    parser.add_argument(
        "--thresholds",
        nargs="+",
        type=float,
        metavar="FLOW",
        help="Flow thresholds; default: THRESHOLDS or the library's generated range.",
    )
    parser.add_argument(
        "--pool-size",
        type=int,
        metavar="WORKERS",
        help="Worker process count; default: POOL_SIZE or automatic selection.",
    )
    parser.add_argument("--median-rank", type=params.MIDDLE, choices=list(params.MIDDLE), help=params.MIDDLE_HELP)
    params.add_selection_arguments(parser)
    args: argparse.Namespace = parser.parse_args()
    return parse_common_cli_arguments(args=args), args


if __name__ == "__main__":
    common_options, cli = _parse_cli_arguments()
    result: int = main(
        working_directory=common_options.working_directory,
        paths_to_process=tuple(cli.paths) if cli.paths else None,
        thresholds=tuple(cli.thresholds) if cli.thresholds else None,
        console_log_level=common_options.console_log_level,
        pool_size=cli.pool_size,
        median_rank=cli.median_rank,
        statistic=cli.statistic,
        representative=cli.representative,
        critical_ranking=cli.critical_ranking,
    )
    print_wrapper_banner(
        wrapper_source="RORB-python/RORB-find-closure-durations.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        leading_blank_line=True,
    )
    if not common_options.no_pause:
        pause_console()
    raise SystemExit(result)
