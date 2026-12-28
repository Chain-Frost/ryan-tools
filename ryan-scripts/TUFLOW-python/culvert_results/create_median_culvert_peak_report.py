# ryan-scripts\TUFLOW-python\culvert_results\create_median_culvert_peak_report.py
"""Create Excel reports of median culvert peaks by AEP and duration.

The median rank selects an actual temporal pattern. For ten contributing
patterns, the upper-middle rule uses the sixth ranked discharge and the
lower-middle rule uses the fifth. The largest selected median discharge governs
the critical duration.

Edit the setting below or use the CLI.

python create_median_culvert_peak_report.py --median-rank lower_middle --no-pause

The script name describes the default. To override it, try
``--statistic median --representative nearest_lower --critical-ranking statistic``.
Custom selections use a selection workbook with separate calculated and
adopted peaks. Use ``--representative none`` to leave adopted fields blank.
"""

from pathlib import Path

from ryan_library.functions import ensemble_settings as params

WRAPPER_VERSION = "2026-12-23.1"

# Check each duration against the study's TP IDs, e.g. ["TP01", "TP02", "TP03"].
# None still flags duplicates. A supplied list also checks for missing and unexpected IDs.
EXPECTED_TPS: list[str] | None = None

# None chooses SUCCESS with a dashboard, INFO without; an explicit level overrides it.
CONSOLE_LOG_LEVEL: str | None = None
INCLUDED_DATA_TYPES: list[str] = ["Nmx", "Cmx", "Chan", "ccA", "RLL_Qmx", "EOF"]
LOCATIONS_TO_INCLUDE: list[str] = []
WORKING_DIR: Path = Path(__file__).absolute().parent
# Relative input/output paths are interpreted relative to WORKING_DIR.
PATHS_TO_PROCESS: list[Path] = []
EXPORT_RAW_MAXIMUMS = False

# None inherits the preset below. Use --help for all choices.
# Example: params.STAT.MEDIAN (midpoint), params.REP.AT_OR_ABOVE and params.RANK.STATISTIC.
#
# Calculate one peak across the TPs for each duration (e.g. "median" averages the middle pair).
STATISTIC: params.Statistic | None = None
# Choose an actual run for its peak and associated results. "none" leaves event fields blank.
REPRESENTATIVE: params.Representative | None = None
# Pick the duration with the largest calculated peak ("statistic") or adopted peak ("representative").
CRITICAL_RANKING: params.CriticalRanking | None = None

# Legacy preset
# UPPER_MIDDLE or LOWER_MIDDLE selects a contributing result in each column.
# For ten finite discharges, choose the sixth or fifth in ascending order.
# The adopted event follows that rank in Q. You can also write "lower_middle".
MEDIAN_RANK: params.MedianRank = params.MIDDLE.UPPER_MIDDLE
USE_LIVE_DASHBOARD = True
LIVE_REFRESH_PER_SECOND = 2.0
LIVE_MAX_ROWS = 10
PAUSE_ON_FINISH = True
LOG_FILE: Path | None = None  # Optional detailed logfile, relative to WORKING_DIR.
FILE_LOG_LEVEL = "INFO"

import argparse  # noqa: I001, RUF100
import sys

from ryan_library.functions.live_dashboard import validate_dashboard_settings
from ryan_library.functions.wrapper_utils import (
    CommonWrapperOptions,
    add_common_cli_arguments,
    change_working_directory,
    parse_common_cli_arguments,
    pause_console,
    print_wrapper_banner,
)
from ryan_library.orchestrators.tuflow.tuflow_culverts_mean import run_culvert_median_report


def main(
    *,
    console_log_level: str | None = None,
    include_data_types: tuple[str, ...] | None = None,
    locations_to_include: tuple[str, ...] | None = None,
    paths_to_process: tuple[Path, ...] | None = None,
    working_directory: Path | None = None,
    live_max_rows: int | None = None,
    live_refresh_per_second: float | None = None,
    use_live_dashboard: bool | None = None,
    log_file: Path | None = None,
    file_log_level: str | None = None,
    export_raw: bool | None = None,
    expected_tps: list[str] | None = None,
    statistic: params.Statistic | None = None,
    representative: params.Representative | None = None,
    critical_ranking: params.CriticalRanking | None = None,
    median_rank: params.MedianRank | None = None,
) -> int:
    """Run the installed library workflow with effective editable and CLI options."""
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/culvert_results/create_median_culvert_peak_report.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
    )
    try:
        effective_rank = params.MIDDLE(MEDIAN_RANK if median_rank is None else median_rank)
        chosen_stat = STATISTIC if statistic is None else statistic
        chosen_rep = REPRESENTATIVE if representative is None else representative
        if median_rank is not None:
            chosen_stat, chosen_rep = statistic, representative
        chosen_ranking = CRITICAL_RANKING if critical_ranking is None else critical_ranking
        selection = None
        if chosen_stat is not None or chosen_rep is not None or chosen_ranking is not None:
            selection = params.policy(
                chosen_stat,
                chosen_rep,
                chosen_ranking,
                default_statistic="median_lower" if effective_rank == params.MIDDLE.LOWER_MIDDLE else "median_upper",
                default_representative=effective_rank,
            )
        script_directory = (
            Path(working_directory if working_directory is not None else WORKING_DIR).expanduser().absolute()
        )
        selected_roots = paths_to_process if paths_to_process is not None else (PATHS_TO_PROCESS or (script_directory,))
        effective_paths = [
            (item if item.is_absolute() else script_directory / item).expanduser().absolute()
            for configured_path in selected_roots
            for item in (Path(configured_path).expanduser(),)
        ]
        selected_locations = locations_to_include if locations_to_include is not None else LOCATIONS_TO_INCLUDE
        effective_locations = tuple(selected_locations) or None
        effective_data_types = tuple(INCLUDED_DATA_TYPES if include_data_types is None else include_data_types)
        effective_dashboard = USE_LIVE_DASHBOARD if use_live_dashboard is None else use_live_dashboard
        effective_refresh = LIVE_REFRESH_PER_SECOND if live_refresh_per_second is None else live_refresh_per_second
        effective_rows = LIVE_MAX_ROWS if live_max_rows is None else live_max_rows
        effective_console_level = CONSOLE_LOG_LEVEL if console_log_level is None else console_log_level
        effective_file_level = FILE_LOG_LEVEL if file_log_level is None else file_log_level
        configured_log_file = LOG_FILE if log_file is None else log_file
        if configured_log_file is not None:
            configured_log_file = Path(configured_log_file).expanduser()
        effective_log_file = (
            None
            if configured_log_file is None
            else (
                (configured_log_file if configured_log_file.is_absolute() else script_directory / configured_log_file)
                .expanduser()
                .absolute()
            )
        )
        validate_dashboard_settings(refresh_per_second=effective_refresh, max_rows=effective_rows)
        if not change_working_directory(target_dir=script_directory):
            return 1

        succeeded = run_culvert_median_report(
            script_directory=script_directory,
            paths_to_process=effective_paths,
            log_level=effective_console_level,
            include_data_types=effective_data_types,
            locations_to_include=effective_locations,
            export_raw=EXPORT_RAW_MAXIMUMS if export_raw is None else export_raw,
            use_live_dashboard=effective_dashboard,
            live_refresh_per_second=effective_refresh,
            live_max_rows=effective_rows,
            log_file=str(effective_log_file) if effective_log_file is not None else None,
            file_log_level=effective_file_level,
            expected_tps=EXPECTED_TPS if expected_tps is None else expected_tps,
            selection=selection,
            median_rank=effective_rank,
        )
    except KeyboardInterrupt:
        print("Create median culvert peak report interrupted.", file=sys.stderr)
        return 130
    except Exception as exc:  # noqa: BLE001 - wrapper converts workflow failures to an exit code
        print(f"Create median culvert peak report failed: {exc}", file=sys.stderr)
        return 1
    return 1 if succeeded is False else 0


def _parse_cli_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Create median culvert peak report. Command-line arguments override editable wrapper settings."
    )
    add_common_cli_arguments(parser=parser)
    parser.add_argument("--export-raw", action=argparse.BooleanOptionalAction, default=None)
    parser.add_argument(
        "--paths-to-process",
        nargs="+",
        type=Path,
        metavar="PATH",
        help="Input directory roots relative to working directory.",
    )
    parser.add_argument("--log-file", type=Path, help="Optional detailed log file.")
    parser.add_argument("--file-log-level", help="File sink severity, e.g. DEBUG.")
    parser.add_argument(
        "--expected-tps", nargs="+", metavar="TP", help="Expected IDs in each duration, e.g. TP01 TP02 TP03."
    )
    params.add_selection_arguments(parser)
    parser.add_argument("--median-rank", type=params.MIDDLE, choices=list(params.MIDDLE), help=params.MIDDLE_HELP)
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_cli_arguments()
    options: CommonWrapperOptions = parse_common_cli_arguments(args=args)
    result = main(
        console_log_level=options.console_log_level,
        include_data_types=options.data_types,
        locations_to_include=options.locations_to_include,
        paths_to_process=tuple(args.paths_to_process) if args.paths_to_process is not None else None,
        working_directory=options.working_directory,
        live_max_rows=options.live_max_rows,
        live_refresh_per_second=options.live_refresh_per_second,
        use_live_dashboard=options.use_live_dashboard,
        log_file=options.log_file,
        file_log_level=options.file_log_level,
        export_raw=args.export_raw,
        expected_tps=args.expected_tps,
        statistic=args.statistic,
        representative=args.representative,
        critical_ranking=args.critical_ranking,
        median_rank=args.median_rank,
    )
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/culvert_results/create_median_culvert_peak_report.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        leading_blank_line=True,
    )
    should_pause = PAUSE_ON_FINISH if options.pause_on_finish is None else options.pause_on_finish
    if should_pause:
        pause_console()
    raise SystemExit(result)
