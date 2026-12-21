# ryan-scripts\\TUFLOW-python\\po_and_timeseries\\calculate_po_closure_durations.py
"""Wrapper for computing closure durations from native TUFLOW PO or a verified PO snapshot.

Edit the settings below or override them with command-line options.
Sampled mode preserves the original count-times-timestep method and output.
Linear and previous-sample interval modes require an explicit project policy,
one threshold and a positive maximum supported observation gap.
All table reports use the existing protected export batch.
"""

from pathlib import Path
from typing import Literal

from ryan_library.functions.tuflow.roadway_closure_reports import POAnnualisationOptions

WRAPPER_VERSION = "2026-12-20.1"
PAUSE_ON_FINISH = True

CONSOLE_LOG_LEVEL = "INFO"
USE_LIVE_DASHBOARD = True
LIVE_REFRESH_PER_SECOND = 2.0
LIVE_MAX_ROWS = 10
LOCATIONS_TO_INCLUDE: list[str] = []
EXPORT_MODE: Literal["excel", "parquet", "both"] = "excel"
MEASUREMENT_TYPE = "Flow"
THRESHOLDS: list[float] | None = None
CLOSURE_METHOD: Literal["sampled", "linear", "previous"] = "sampled"
HYDRAULIC_FIELD: Literal["discharge", "depth", "velocity"] = "discharge"
MAX_GAP_HOURS: float | None = None
POLICY_DESCRIPTION = ""
MAGNITUDE = False
# Optional explicit complete-design-cohort mapping and annualisation policy.
# See the RT2-G work record and POAnnualisationOptions; None disables AATOC.
ANNUALISATION_OPTIONS: POAnnualisationOptions | None = None
WORKING_DIR: Path = Path(__file__).absolute().parent
# Optional explicit folder roots to scan. If left empty, the wrapper scans WORKING_DIR recursively.
PATHS_TO_PROCESS: list[Path] = []
# Interval mode only. Path to a PO Parquet snapshot directory, relative to WORKING_DIR if needed.
PO_PARQUET_SNAPSHOT: Path | None = None
# WORKING_DIR: Path = Path(r"E:\path\to\custom\directory")

import argparse

from loguru import logger

from ryan_library.functions.hydrology.roadway_closure import TrafficabilityPolicy
from ryan_library.functions.tuflow.roadway_closure_reports import POIntervalOptions
from ryan_library.functions.wrapper_utils import (
    CommonWrapperOptions,
    add_common_cli_arguments,
    add_export_mode_cli_argument,
    change_working_directory,
    parse_common_cli_arguments,
    pause_console,
    print_wrapper_banner,
)
from ryan_library.orchestrators.tuflow.closure_durations import run_closure_durations


def main(
    *,
    console_log_level: str | None = None,
    locations_to_include: tuple[str, ...] | None = None,
    export_mode: Literal["excel", "parquet", "both"] | None = None,
    paths_to_process: tuple[Path, ...] | None = None,
    po_parquet_snapshot: Path | None = None,
    working_directory: Path | None = None,
    use_live_dashboard: bool | None = None,
    live_refresh_per_second: float | None = None,
    live_max_rows: int | None = None,
    thresholds: list[float] | None = None,
    measurement_type: str | None = None,
    closure_method: Literal["sampled", "linear", "previous"] | None = None,
    hydraulic_field: Literal["discharge", "depth", "velocity"] | None = None,
    max_gap_hours: float | None = None,
    policy_description: str | None = None,
    magnitude: bool | None = None,
) -> int:
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/po_and_timeseries/calculate_po_closure_durations.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
    )
    script_directory: Path = (
        Path(working_directory if working_directory is not None else WORKING_DIR).expanduser().absolute()
    )
    configured_paths = PATHS_TO_PROCESS if paths_to_process is None else paths_to_process
    snapshot_setting = PO_PARQUET_SNAPSHOT if po_parquet_snapshot is None else po_parquet_snapshot
    snapshot_path = (script_directory / snapshot_setting.expanduser()).absolute() if snapshot_setting else None
    effective_paths_to_process = [
        path.absolute() if path.is_absolute() else (script_directory / path).absolute()
        for configured_path in (configured_paths or (script_directory,))
        for path in (Path(configured_path).expanduser(),)
    ]
    if not change_working_directory(target_dir=script_directory):
        return 1

    effective_console_log_level: str = CONSOLE_LOG_LEVEL if console_log_level is None else console_log_level
    effective_locations: tuple[str, ...] | None = (
        tuple(LOCATIONS_TO_INCLUDE if locations_to_include is None else locations_to_include) or None
    )
    effective_export_mode: Literal["excel", "parquet", "both"] = export_mode or EXPORT_MODE
    try:
        effective_thresholds = THRESHOLDS if thresholds is None else thresholds
        interval_options = _interval_options(
            method=CLOSURE_METHOD if closure_method is None else closure_method,
            thresholds=effective_thresholds,
            field=HYDRAULIC_FIELD if hydraulic_field is None else hydraulic_field,
            max_gap_hours=MAX_GAP_HOURS if max_gap_hours is None else max_gap_hours,
            description=POLICY_DESCRIPTION if policy_description is None else policy_description,
            magnitude=MAGNITUDE if magnitude is None else magnitude,
        )
        if snapshot_path is not None and configured_paths:
            msg = "Set either PO_PARQUET_SNAPSHOT or PATHS_TO_PROCESS for a closure report"
            raise ValueError(msg)
        outcome = run_closure_durations(
            paths=effective_paths_to_process if snapshot_path is None else None,
            po_parquet_snapshot=snapshot_path,
            thresholds=effective_thresholds if interval_options is None else None,
            data_type=MEASUREMENT_TYPE if measurement_type is None else measurement_type,
            interval_options=interval_options,
            allowed_locations=effective_locations,
            log_level=effective_console_log_level,
            export_mode=effective_export_mode,
            use_live_dashboard=USE_LIVE_DASHBOARD if use_live_dashboard is None else use_live_dashboard,
            live_refresh_per_second=(
                LIVE_REFRESH_PER_SECOND if live_refresh_per_second is None else live_refresh_per_second
            ),
            live_max_rows=LIVE_MAX_ROWS if live_max_rows is None else live_max_rows,
        )
    except KeyboardInterrupt:
        logger.warning("Closure-duration workflow interrupted.")
        return 130
    except Exception:  # noqa: BLE001 - CLI boundary must return nonzero for unexpected workflow failure
        logger.exception("Closure-duration workflow failed.")
        return 1
    return 1 if outcome is False else 0


def _interval_options(
    *,
    method: Literal["sampled", "linear", "previous"],
    thresholds: list[float] | None,
    field: Literal["discharge", "depth", "velocity"],
    max_gap_hours: float | None,
    description: str,
    magnitude: bool,
) -> POIntervalOptions | None:
    if method == "sampled":
        if ANNUALISATION_OPTIONS is not None:
            msg = "Annualisation requires explicit interval mode"
            raise ValueError(msg)
        return None
    if thresholds is None or len(thresholds) != 1 or max_gap_hours is None:
        msg = "Interval mode requires exactly one threshold and --max-gap-hours"
        raise ValueError(msg)
    return POIntervalOptions(
        TrafficabilityPolicy(field, thresholds[0], description, magnitude),
        max_gap_hours,
        method,
        ANNUALISATION_OPTIONS,
    )


def _parse_cli_arguments() -> tuple[CommonWrapperOptions, argparse.Namespace]:
    parser = argparse.ArgumentParser(
        description=(
            "Compute closure durations from PO files using the legacy sampled method or explicit interval policy. "
            "Raw CSV and gzip-Parquet tables are included; --export-mode selects formatted reports."
        )
    )
    add_common_cli_arguments(parser=parser)
    add_export_mode_cli_argument(parser=parser)
    parser.add_argument("--measurement-type", help="Exact PO measurement label; use actual depth, not water level.")
    parser.add_argument("--thresholds", type=float, nargs="+", help="Closure thresholds; interval mode requires one.")
    parser.add_argument("--closure-method", choices=("sampled", "linear", "previous"))
    parser.add_argument("--hydraulic-field", choices=("discharge", "depth", "velocity"))
    parser.add_argument(
        "--po-parquet-snapshot", type=Path, help="Read a verified PO Parquet snapshot directory in interval mode."
    )
    parser.add_argument("--max-gap-hours", type=float, help="Maximum supported spacing in interval mode.")
    parser.add_argument("--policy-description", help="Project-specific closure policy and source.")
    parser.add_argument("--magnitude", action=argparse.BooleanOptionalAction, default=None)
    args = parser.parse_args()
    return parse_common_cli_arguments(args=args), args


if __name__ == "__main__":
    common_options, cli = _parse_cli_arguments()
    result: int = main(
        console_log_level=common_options.console_log_level,
        locations_to_include=common_options.locations_to_include,
        export_mode=cli.export_mode,
        thresholds=cli.thresholds,
        measurement_type=cli.measurement_type,
        po_parquet_snapshot=cli.po_parquet_snapshot,
        closure_method=cli.closure_method,
        hydraulic_field=cli.hydraulic_field,
        max_gap_hours=cli.max_gap_hours,
        policy_description=cli.policy_description,
        magnitude=cli.magnitude,
        working_directory=common_options.working_directory,
        use_live_dashboard=common_options.use_live_dashboard,
        live_refresh_per_second=common_options.live_refresh_per_second,
        live_max_rows=common_options.live_max_rows,
    )
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/po_and_timeseries/calculate_po_closure_durations.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        leading_blank_line=True,
    )
    should_pause = PAUSE_ON_FINISH if common_options.pause_on_finish is None else common_options.pause_on_finish
    if should_pause:
        pause_console()
    raise SystemExit(result)
