r"""Batch nested-frequency rainfall from TUFLOW 2d_code active polygon footprints.

Edit the settings below, then preview the catchment/event matrix. Production
requires --write; live ARR requests additionally require --allow-network and a
bounded request budget. Existing outputs and cache receipts are never replaced.
See docs/work/2026-12-07-nested-storm-batch.md for a worked example.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

WRAPPER_VERSION = "2026.12.20.1"

# Explicit input rows can specify path, layer, catchment_id, group_by, code_field,
# and accept_mixed_codes. A plain path uses the sole layer and filename stem.
CATCHMENT_FILES: list[str | dict[str, Any]] = []
SEARCH_DIRECTORIES: list[str] = []
FILE_PATTERNS = ["2d_code*.gpkg", "2d_code*.shp"]
RECURSIVE = False

# The provider's scalar request datum remains unconfirmed (#369); select explicitly.
ARR_REQUEST_CRS: str | None = None
# For offline WA v1.2 data, provide the extracted root and original tokens.
# WA uses GDA94, 1990, unity ARF and explicit project losses. AEPS applies to ARR only.
WA_ROOT: Path | None = None
WA_TOKENS: list[str] = []
WA_SAMPLING = "centroid"
AEPS = ["50%", "20%", "10%", "5%", "2%", "1%", "0.5%", "0.2%"]
DURATIONS_MIN = [60, 180, 360, 720, 1440, 4320]
TIMESTEP_MIN = 5
LOADING_PATTERNS = ["FL", "ML", "BL"]
IFD_BASELINE_YEAR = 2030
INCLUDE_BASELINE = True
CLIMATE_SCENARIOS: list[str] = []  # e.g. ["2050:SSP2"]
APPLY_ARF = False  # Unity at every duration; opt in to calculated ARR factors.

# Specify project values, e.g. {"spec": {"initial_loss_mm": 15,
# "continuing_loss_mm_per_hour": 2}, "mode": "burst"}. Zero is valid.
LOSSES: dict[str, Any] = {}
CATCHMENT_OVERRIDES: dict[str, dict[str, Any]] = {}
EVENT_LOSS_OVERRIDES: list[dict[str, Any]] = []

OUTPUT = Path("nested_storms")
ARR_CACHE = Path("nested_storm_arr_cache")
CACHE_SNAPSHOT = "arr_2026"
EXPORT_GROSS = True
EXPORT_EXCESS = False
EXPORT_MODE = "independent"
WRITE_QA_WORKBOOK = True
WRITE_PLOTS = False
WRITE = False
ALLOW_NETWORK = False
MAX_REQUESTS = 0
CONSOLE_LOG_LEVEL = "SUCCESS"
PAUSE_ON_FINISH = False

import argparse
import json
from typing import cast

from loguru import logger

from ryan_library.functions.hydrology.nested_storm_catchments import CatchmentInput, discover_catchments
from ryan_library.functions.hydrology.nested_storm_tuflow import RainKind
from ryan_library.functions.hydrology.nested_storms import Loading
from ryan_library.functions.versioning import get_tools_version
from ryan_library.orchestrators.hydrology.nested_storm_batch import BatchConfig, prepare_batch, run_batch


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catchment-files", nargs="+", default=CATCHMENT_FILES)
    parser.add_argument(
        "--catchment-json", type=json.loads, help="Override catchment files with paths or structured input objects"
    )
    parser.add_argument("--search-directories", nargs="+", default=SEARCH_DIRECTORIES)
    parser.add_argument("--file-patterns", nargs="+", default=FILE_PATTERNS)
    parser.add_argument("--recursive", action=argparse.BooleanOptionalAction, default=RECURSIVE)
    parser.add_argument("--arr-request-crs", default=ARR_REQUEST_CRS, choices=["EPSG:4326", "EPSG:4283"])
    parser.add_argument("--aeps", nargs="+")
    parser.add_argument("--wa-root", type=Path, default=WA_ROOT)
    parser.add_argument("--wa-tokens", nargs="+", default=WA_TOKENS)
    parser.add_argument("--wa-sampling", choices=["centroid", "polygon"], default=WA_SAMPLING)
    parser.add_argument("--durations-min", nargs="+", type=int, default=DURATIONS_MIN)
    parser.add_argument("--timestep-min", type=int, default=TIMESTEP_MIN)
    parser.add_argument("--loading-patterns", nargs="+", default=LOADING_PATTERNS)
    parser.add_argument("--ifd-baseline-year", type=int)
    parser.add_argument("--include-baseline", action=argparse.BooleanOptionalAction, default=INCLUDE_BASELINE)
    parser.add_argument("--climate-scenarios", nargs="*", default=CLIMATE_SCENARIOS)
    parser.add_argument(
        "--apply-arf",
        action=argparse.BooleanOptionalAction,
        default=APPLY_ARF,
        help="Apply duration-specific ARR areal reduction factors (shipped default: ARF = 1.0)",
    )
    parser.add_argument("--losses", type=json.loads, default=LOSSES)
    parser.add_argument("--catchment-overrides", type=json.loads, default=CATCHMENT_OVERRIDES)
    parser.add_argument("--event-loss-overrides", type=json.loads, default=EVENT_LOSS_OVERRIDES)
    parser.add_argument("--output", type=Path, default=OUTPUT)
    parser.add_argument("--arr-cache", type=Path, default=ARR_CACHE)
    parser.add_argument("--cache-snapshot", default=CACHE_SNAPSHOT)
    parser.add_argument("--export-gross", action=argparse.BooleanOptionalAction, default=EXPORT_GROSS)
    parser.add_argument("--export-excess", action=argparse.BooleanOptionalAction, default=EXPORT_EXCESS)
    parser.add_argument("--export-mode", choices=["independent", "combined"], default=EXPORT_MODE)
    parser.add_argument("--write-qa-workbook", action=argparse.BooleanOptionalAction, default=WRITE_QA_WORKBOOK)
    parser.add_argument("--write-plots", action=argparse.BooleanOptionalAction, default=WRITE_PLOTS)
    parser.add_argument("--write", action=argparse.BooleanOptionalAction, default=WRITE)
    parser.add_argument("--allow-network", action=argparse.BooleanOptionalAction, default=ALLOW_NETWORK)
    parser.add_argument("--max-requests", type=int, default=MAX_REQUESTS)
    parser.add_argument("--console-log-level", default=CONSOLE_LOG_LEVEL)
    parser.add_argument("--pause", action=argparse.BooleanOptionalAction, default=PAUSE_ON_FINISH)
    parser.add_argument("--version", action="version", version=f"{WRAPPER_VERSION} / ryan-tools {get_tools_version()}")
    return parser


def _input(value: str | dict[str, Any]) -> CatchmentInput:
    if isinstance(value, str):
        return CatchmentInput(Path(value))
    settings = dict(value)
    settings["path"] = Path(settings["path"])
    return CatchmentInput(**settings)


def _climate(value: str) -> tuple[int, str]:
    year, ssp = value.split(":")
    return int(year), ssp


def main(argv: list[str] | None = None) -> int:  # noqa: C901 - Validate source selection at the CLI boundary.
    args = _parser().parse_args(argv)
    logger.remove()
    import sys

    logger.add(sys.stderr, level=args.console_log_level)
    try:
        wa = args.wa_root is not None
        if wa and args.aeps is not None:
            msg = "Select --wa-tokens instead of --aeps for the WA grid"
            raise ValueError(msg)
        if args.arr_request_crs is None and not wa:
            msg = "Select --arr-request-crs explicitly (EPSG:4326 or EPSG:4283)"
            raise ValueError(msg)
        inputs = discover_catchments(
            tuple(
                _input(row)
                for row in (args.catchment_json if args.catchment_json is not None else args.catchment_files)
            ),
            tuple(Path(directory) for directory in args.search_directories),
            args.file_patterns,
            recursive=args.recursive,
        )
        kinds: list[RainKind] = []
        if args.export_gross:
            kinds.append("gross")
        if args.export_excess:
            kinds.append("excess")
        config = BatchConfig(
            catchment_inputs=inputs,
            request_crs=args.arr_request_crs or "EPSG:4283",
            wa_root=args.wa_root.absolute() if wa else None,
            wa_tokens=tuple(args.wa_tokens),
            wa_sampling=args.wa_sampling,
            aeps=() if wa else tuple(args.aeps or AEPS),
            durations=tuple(args.durations_min),
            timestep=args.timestep_min,
            loadings=cast("tuple[Loading, ...]", tuple(args.loading_patterns)),
            include_baseline=args.include_baseline,
            climate_scenarios=tuple(_climate(v) for v in args.climate_scenarios),
            baseline_year=args.ifd_baseline_year
            if args.ifd_baseline_year is not None
            else (1990 if wa else IFD_BASELINE_YEAR),
            apply_arf=args.apply_arf,
            losses=args.losses,
            output=args.output.absolute(),
            cache=args.arr_cache.absolute(),
            snapshot=args.cache_snapshot,
            catchment_overrides=args.catchment_overrides,
            event_loss_overrides=tuple(args.event_loss_overrides),
            kinds=tuple(kinds),
            mode=args.export_mode,
            workbook=args.write_qa_workbook,
            plots=args.write_plots,
            allow_network=args.allow_network,
            max_requests=args.max_requests,
        )
        plan = prepare_batch(config)
        print(f"Nested storm batch {WRAPPER_VERSION} / ryan-tools {get_tools_version()}")
        for c in plan.catchments:
            print(
                f"{c.identity}: {c.area_km2:.6g} km²; ARF {plan.areas[c.identity]:.6g} km²; "
                f"{c.longitude:.8f}, {c.latitude:.8f}; {'; '.join(c.warnings)}"
            )
        print(
            f"{len(plan.catchments)} catchments x {len(plan.events)} events = "
            f"{len(plan.catchments) * len(plan.events)} rainfall series"
        )
        if wa:
            print(
                f"Offline GDA94 WA {config.wa_sampling}, 1990, ARF 1.0. Tokens: {config.wa_tokens}. Grid verified on write."
            )
        else:
            max_points = len(plan.catchments) * (int(config.include_baseline) + int(bool(config.climate_scenarios)))
            print(
                f"At most {max_points} distinct point/layer requests before cache reuse; live budget {config.max_requests}."
            )
        if not args.write:
            print("Preview only: no requests or files written. Use --write for generation.")
            return 0
        success = run_batch(plan)
        if success:
            logger.success("Completed batch: {}", config.output)
        else:
            logger.error("Batch incomplete; inspect QA reports: {}", config.output)
        return 0 if success else 1
    except Exception as exc:  # noqa: BLE001 - report failures at the CLI boundary
        logger.error("Batch stopped: {}", exc)
        return 1
    finally:
        if args.pause:
            input("Press Enter to exit...")


if __name__ == "__main__":
    raise SystemExit(main())
