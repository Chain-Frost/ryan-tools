# ryan-scripts\TUFLOW-python\culvert_results\create_mean_culvert_peak_report.py
"""Create Excel reports of arithmetic-mean culvert peaks by AEP and duration.

Each group reports a mean discharge and adopts values from one actual temporal
pattern selected relative to that mean. Critical duration defaults to the
largest calculated mean discharge. It can instead follow the adopted discharge.

Edit the settings below or use the CLI. For example, select the lowest
discharge at or above the mean and rank durations using that adopted discharge.

python create_mean_culvert_peak_report.py --mean-representative at_or_above --critical-ranking representative --no-pause

The script name describes the default. To override it, try
``--statistic median --representative nearest_lower --critical-ranking statistic``.
Custom selections use a selection workbook with separate calculated and
adopted peaks. Use ``--representative none`` to leave adopted fields blank.

Repeat ``--selection NAME STATISTIC REPRESENTATIVE RANKING`` for one workbook
comparing multiple named selections on the same inputs. For example, use
``--selection midpoint median none statistic --selection upper median_upper upper_middle representative``.
The workbook lists each policy, all duration results and each selection's critical durations.
"""

from pathlib import Path

from ryan_library.functions import ensemble_settings as params

WRAPPER_VERSION = "2026-12-23.1"

# Check each duration against the study's TP IDs, e.g. ["TP01", "TP02", "TP03"].
# None still flags duplicates. A supplied list also checks for missing and unexpected IDs.
EXPECTED_TPS: list[str] | None = None

# Optional comparison. Each row contains a name, statistic, representative rule and ranking.
# Example: ("midpoint", "median", "none", "statistic").
# Leave empty for a single report. CLI --selection entries replace this list.
PEAK_SELECTIONS: list[tuple[str, str, str, str]] = []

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
CRITICAL_RANKING: params.CriticalRanking = params.RANK.STATISTIC

# Legacy preset
# Choose the temporal pattern whose discharge supplies the adopted Q, V and levels.
# NEAREST_LOWER and NEAREST_UPPER choose the nearest discharge and resolve equal
# distances toward the lower or higher value. AT_OR_BELOW and AT_OR_ABOVE choose
# the closest discharge on that side of the mean. You can also write "at_or_above".
MEAN_REPRESENTATIVE: params.MeanRepresentative = params.MEAN.NEAREST_LOWER
USE_LIVE_DASHBOARD = True
LIVE_REFRESH_PER_SECOND = 2.0
LIVE_MAX_ROWS = 10
PAUSE_ON_FINISH = True
LOG_FILE: Path | None = None  # Optional detailed logfile, relative to WORKING_DIR.
FILE_LOG_LEVEL = "INFO"

import argparse  # noqa: I001, RUF100
from collections.abc import Sequence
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
from ryan_library.orchestrators.tuflow.tuflow_culverts_mean import run_culvert_mean_report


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
    selections: Sequence[Sequence[str]] | None = None,
    expected_tps: list[str] | None = None,
    statistic: params.Statistic | None = None,
    representative: params.Representative | None = None,
    mean_representative: params.MeanRepresentative | None = None,
    critical_ranking: params.CriticalRanking | None = None,
) -> int:
    """Run the installed library workflow with effective editable and CLI options."""
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/culvert_results/create_mean_culvert_peak_report.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
    )
    try:
        comparison = params.comparison_policies(
            PEAK_SELECTIONS,
            selections,
            single_override=any(
                value is not None for value in (statistic, representative, mean_representative, critical_ranking)
            ),
        )
        effective_representative = params.MEAN(
            MEAN_REPRESENTATIVE if mean_representative is None else mean_representative
        )
        effective_ranking = params.RANK(CRITICAL_RANKING if critical_ranking is None else critical_ranking)
        chosen_stat = STATISTIC if statistic is None else statistic
        chosen_rep = REPRESENTATIVE if representative is None else representative
        if mean_representative is not None and representative is None:
            chosen_rep = None
        selection = None
        if not comparison and (chosen_stat is not None or chosen_rep is not None):
            selection = params.policy(
                chosen_stat,
                chosen_rep,
                CRITICAL_RANKING if critical_ranking is None else critical_ranking,
                default_statistic="mean",
                default_representative=effective_representative,
                default_ranking=params.RANK.STATISTIC,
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

        succeeded = run_culvert_mean_report(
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
            selections=comparison or None,
            mean_representative=effective_representative,
            critical_ranking=effective_ranking,
        )
    except KeyboardInterrupt:
        print("Create mean culvert peak report interrupted.", file=sys.stderr)
        return 130
    except Exception as exc:  # noqa: BLE001 - wrapper converts workflow failures to an exit code
        print(f"Create mean culvert peak report failed: {exc}", file=sys.stderr)
        return 1
    return 1 if succeeded is False else 0


def _parse_cli_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Create mean culvert peak report. Command-line arguments override editable wrapper settings."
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
    parser.add_argument("--mean-representative", type=params.MEAN, choices=list(params.MEAN), help=params.MEAN_HELP)
    parser.add_argument(
        "--expected-tps", nargs="+", metavar="TP", help="Expected IDs in each duration, e.g. TP01 TP02 TP03."
    )
    params.add_selection_arguments(parser)
    params.add_comparison_argument(parser)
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
        selections=args.selection,
        expected_tps=args.expected_tps,
        statistic=args.statistic,
        representative=args.representative,
        mean_representative=args.mean_representative,
        critical_ranking=args.critical_ranking,
    )
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/culvert_results/create_mean_culvert_peak_report.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        leading_blank_line=True,
    )
    should_pause = PAUSE_ON_FINISH if options.pause_on_finish is None else options.pause_on_finish
    if should_pause:
        pause_console()
    raise SystemExit(result)
