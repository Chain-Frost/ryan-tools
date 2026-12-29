# ryan-scripts\TUFLOW-python\po_and_timeseries\create_pomm_mean_peak_report.py
r"""Wrapper Script: POMM Mean Peak Reports.

This script locates TUFLOW POMM/RLL_Qmx CSV outputs in the working directory and produces a
timestamped Excel workbook summarizing mean peak values across AEPs and durations.
Users can edit the hard-coded constants in this file to control data inclusion and filtering logic,
or use command-line arguments to override these settings. The report lists the arithmetic mean and the
actual temporal pattern (TP) selected to represent it. Critical duration can use either value.

The default output is ``<timestamp>_mean_peaks.xlsx`` saved in the working directory.

Examples
--------
    python create_pomm_mean_peak_report.py --critical-ranking statistic --mean-representative at_or_above --no-pause
    python create_pomm_mean_peak_report.py --working-directory E:\TUFLOW\Results --locations PO_01 PO_02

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

# None inherits the preset below. Use --help for all choices.
# Example: params.STAT.MEDIAN (midpoint), params.REP.AT_OR_ABOVE and params.RANK.STATISTIC.
#
# Calculate one peak across the TPs for each duration (e.g. "median" averages the middle pair).
STATISTIC: params.Statistic | None = None
# Choose an actual run for its peak and associated results. "none" leaves event fields blank.
REPRESENTATIVE: params.Representative | None = None
# Pick the duration with the largest calculated peak ("statistic") or adopted peak ("representative").
CRITICAL_RANKING: params.CriticalRanking | None = None  # Defaults to representative with an event.

# Legacy preset
# Choose a real TP relative to the inclusive arithmetic mean. For [0, 8], the mean is 4.
# NEAREST_LOWER selects 0 and NEAREST_UPPER selects 8. AT_OR_BELOW and AT_OR_ABOVE
# always choose a value on the specified side. Equivalent text includes "nearest_lower".
MEAN_REPRESENTATIVE: params.MeanRepresentative = params.MEAN.NEAREST_LOWER

EXPECTED_TP_COUNT: int = 10
# Check missing durations only within each group's sampled range.
# Edit this list to match the study's adopted ARR duration schedule (minutes).
STANDARD_DURATIONS_MINUTES: list[int] = [
    10,
    15,
    20,
    25,
    30,
    45,
    60,
    90,
    120,
    180,
    270,
    360,
    540,
    720,
    1080,
    1440,
    1800,
    2160,
    2880,
    4320,
    5760,
    7200,
    8640,
    10080,
]

CONSOLE_LOG_LEVEL = "INFO"  # or "DEBUG"
USE_LIVE_DASHBOARD = True
LIVE_REFRESH_PER_SECOND = 2.0
LIVE_MAX_ROWS = 10
PAUSE_ON_FINISH = True
# Toggle to include the combined POMM sheet in the Excel export.
INCLUDE_POMM: bool = False
# Update this list to restrict processing to specific PO/Location values.
# Leave empty to include every location found in the POMM files.
LOCATIONS_TO_INCLUDE: list[str] = []
# Toggle which data types are included; defaults cover POMM peaks and RLL_Qmx.
INCLUDE_DATA_TYPES: list[str] = ["POMM", "RLL_Qmx"]
# Change the working directory
WORKING_DIR: Path = Path(__file__).absolute().parent
# Optional explicit folder roots to scan. If left empty, the wrapper scans WORKING_DIR recursively.
PATHS_TO_PROCESS: list[Path] = []
# WORKING_DIR: Path = Path(r"E:\path\to\custom\directory")

import argparse  # noqa: I001, RUF100
from collections.abc import Sequence

from loguru import logger

from ryan_library.functions.wrapper_utils import (
    CommonWrapperOptions,
    add_common_cli_arguments,
    change_working_directory,
    parse_common_cli_arguments,
    pause_console,
    print_wrapper_banner,
)
from ryan_library.orchestrators.tuflow.pomm_max_items import export_mean_peak_report


def main(
    *,
    console_log_level: str | None = None,
    include_data_types: tuple[str, ...] | None = None,
    locations_to_include: tuple[str, ...] | None = None,
    paths_to_process: tuple[Path, ...] | None = None,
    working_directory: Path | None = None,
    use_live_dashboard: bool | None = None,
    live_refresh_per_second: float | None = None,
    live_max_rows: int | None = None,
    selections: Sequence[Sequence[str]] | None = None,
    expected_tps: list[str] | None = None,
    statistic: params.Statistic | None = None,
    representative: params.Representative | None = None,
    mean_representative: params.MeanRepresentative | None = None,
    critical_ranking: params.CriticalRanking | None = None,
) -> int:
    """Export a POMM peak workbook using the mean preset or explicit settings.

    Parameters
    ----------
    console_log_level : str, optional
        Minimum message level on the console.
    include_data_types : tuple of str, optional
        Result types to include in the search.
    locations_to_include : tuple of str, optional
        Restrict reporting to these locations. An empty tuple removes the filter.
    paths_to_process : tuple of Path, optional
        Search roots for the result files.
    working_directory : Path, optional
        Change to this directory before discovering results and writing the workbook.
    use_live_dashboard : bool, optional
        Display processing progress.
    live_refresh_per_second : float, optional
        Dashboard refresh frequency in Hz.
    live_max_rows : int, optional
        Limit the number of rows displayed on the dashboard.
    selections : sequence of sequences of str, optional
        Named policies in name, statistic, representative and ranking order.
        Use these for a comparison workbook on one population.
    expected_tps : list of str, optional
        Planned temporal pattern IDs for coverage checks within each duration.
    statistic : Statistic, optional
        Quantity calculated across contributing peaks.
    representative : Representative, optional
        Rule for selecting an observed event or leaving event fields blank.
    mean_representative : MeanRepresentative, optional
        Choose a run relative to the inclusive mean for the mean preset.
    critical_ranking : CriticalRanking, optional
        Rank durations by the calculated statistic or the adopted event peak.

    Returns
    -------
    int
        Zero on success, 1 on failure or 130 when export is interrupted.

    Notes
    -----
    Omitted overrides use the editable settings. See
    ``ryan_library.functions.tuflow.pomm_statistics.find_aep_dur_mean``
    for the preset's population, units and source event selection.
    """
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/po_and_timeseries/create_pomm_mean_peak_report.py",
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
        ranking = params.RANK(
            critical_ranking
            if critical_ranking is not None
            else (CRITICAL_RANKING if CRITICAL_RANKING is not None else params.RANK.REPRESENTATIVE)
        )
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
                default_ranking=params.RANK.REPRESENTATIVE,
            )
    except ValueError as exc:
        logger.error("Invalid POMM mean setting. {} {} {}", exc, params.MEAN_HELP, params.RANK_HELP)
        return 1

    target_directory: Path = (WORKING_DIR if working_directory is None else working_directory).expanduser().absolute()
    if not change_working_directory(target_dir=target_directory):
        return 1

    effective_data_types: tuple[str, ...] = tuple(
        INCLUDE_DATA_TYPES if include_data_types is None else include_data_types
    )
    effective_locations: tuple[str, ...] = tuple(
        LOCATIONS_TO_INCLUDE if locations_to_include is None else locations_to_include
    )
    effective_paths: tuple[Path, ...] = tuple(PATHS_TO_PROCESS if paths_to_process is None else paths_to_process)

    try:
        outcome = export_mean_peak_report(
            script_directory=target_directory,
            paths_to_process=effective_paths if paths_to_process is not None or PATHS_TO_PROCESS else None,
            log_level=CONSOLE_LOG_LEVEL if console_log_level is None else console_log_level,
            include_pomm=INCLUDE_POMM,
            locations_to_include=effective_locations or None,
            include_data_types=effective_data_types,
            use_live_dashboard=USE_LIVE_DASHBOARD if use_live_dashboard is None else use_live_dashboard,
            live_refresh_per_second=(
                LIVE_REFRESH_PER_SECOND if live_refresh_per_second is None else live_refresh_per_second
            ),
            live_max_rows=LIVE_MAX_ROWS if live_max_rows is None else live_max_rows,
            standard_durations=STANDARD_DURATIONS_MINUTES,
            expected_tp_count=EXPECTED_TP_COUNT,
            expected_tps=EXPECTED_TPS if expected_tps is None else expected_tps,
            selection=selection,
            selections=comparison or None,
            mean_representative=effective_representative,
            critical_ranking=ranking,
        )
    except KeyboardInterrupt:
        logger.warning("POMM mean peak report interrupted.")
        return 130
    except Exception:
        logger.exception("POMM mean peak report failed.")
        return 1
    return 1 if outcome is False else 0


def _parse_cli_arguments() -> tuple[CommonWrapperOptions, argparse.Namespace]:
    """Parse command-line arguments to override script defaults."""
    parser = argparse.ArgumentParser(
        description=(
            "Combine mean POMM peak statistics into a timestamped Excel report "
            "(e.g., 20240131-1530_mean_peaks.xlsx). "
            "Command-line options override the script defaults."
        ),
        epilog=r"""Example:
  python create_pomm_mean_peak_report.py --working-directory E:\TUFLOW\Results --critical-ranking statistic --mean-representative at_or_above --no-pause""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    add_common_cli_arguments(parser=parser)
    parser.add_argument("--mean-representative", type=params.MEAN, choices=list(params.MEAN), help=params.MEAN_HELP)
    parser.add_argument(
        "--expected-tps", nargs="+", metavar="TP", help="Expected IDs in each duration, e.g. TP01 TP02 TP03."
    )
    params.add_selection_arguments(parser)
    params.add_comparison_argument(parser)
    args: argparse.Namespace = parser.parse_args()
    return parse_common_cli_arguments(args=args), args


if __name__ == "__main__":
    common_options, cli = _parse_cli_arguments()
    result: int = main(
        console_log_level=common_options.console_log_level,
        include_data_types=common_options.data_types,
        locations_to_include=common_options.locations_to_include,
        working_directory=common_options.working_directory,
        use_live_dashboard=common_options.use_live_dashboard,
        live_refresh_per_second=common_options.live_refresh_per_second,
        live_max_rows=common_options.live_max_rows,
        selections=cli.selection,
        expected_tps=cli.expected_tps,
        statistic=cli.statistic,
        representative=cli.representative,
        mean_representative=cli.mean_representative,
        critical_ranking=cli.critical_ranking,
    )
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/po_and_timeseries/create_pomm_mean_peak_report.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        leading_blank_line=True,
    )
    if PAUSE_ON_FINISH and not common_options.no_pause:
        pause_console()
    raise SystemExit(result)
