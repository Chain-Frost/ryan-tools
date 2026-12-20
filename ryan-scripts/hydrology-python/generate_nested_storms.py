"""Generate nested storms from --config JSON events or one or more 2d_code catchments.

Preview by default. Use --write to publish and --allow-network for live ARR.
See docs/work/2026-12-07-nested-storm-batch.md for catchment examples.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

WRAPPER_VERSION = "2026.12.20.2"

# Set CONFIG for JSON events. Otherwise use the catchment settings below.
CONFIG: Path | None = None
KIND = "gross"
BOUNDARY_NAME: str | None = None
CATCHMENT_JSON: list[str | dict[str, Any]] | None = None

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

OUTPUT: Path | None = None  # Defaults to nested_storms for catchments. Required for JSON writes.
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
import sys

from loguru import logger

from ryan_library.functions.versioning import get_tools_version
from ryan_library.orchestrators.hydrology.nested_storm_events import generate_events


def _parser(argv: list[str] | None = None) -> argparse.ArgumentParser:
    # Register only the selected mode so incompatible flags cannot be silently ignored.
    source = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    source.add_argument(
        "--config", type=Path, default=CONFIG, help="JSON event list. Use --config FILE --help for its options."
    )
    selected, _ = source.parse_known_args(argv)
    parser = argparse.ArgumentParser(description=__doc__, parents=[source], allow_abbrev=False)
    parser.add_argument("--version", action="version", version=f"{WRAPPER_VERSION} / ryan-tools {get_tools_version()}")
    parser.add_argument("--output", type=Path, default=OUTPUT)
    parser.add_argument("--write", action=argparse.BooleanOptionalAction, default=WRITE)
    parser.add_argument("--allow-network", action=argparse.BooleanOptionalAction, default=ALLOW_NETWORK)
    parser.add_argument("--pause", action=argparse.BooleanOptionalAction, default=PAUSE_ON_FINISH)
    parser.add_argument("--console-log-level", default=CONSOLE_LOG_LEVEL)
    if selected.config is not None:
        parser.add_argument("--kind", choices=("gross", "excess"), default=KIND)
        parser.add_argument("--boundary-name", default=BOUNDARY_NAME)
        return parser
    from ryan_library.orchestrators.hydrology.nested_storm_batch import add_catchment_options

    add_catchment_options(parser, globals())
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser(argv).parse_args(argv)
    try:
        logger.remove()
        logger.add(sys.stderr, level=args.console_log_level)
        if args.config is not None:
            print(f"Nested storms {WRAPPER_VERSION} (experimental; {args.kind} rainfall)")
            print(
                generate_events(
                    args.config,
                    output=args.output,
                    kind=args.kind,
                    boundary_name=args.boundary_name,
                    write=args.write,
                    allow_network=args.allow_network,
                )
            )
            return 0

        from ryan_library.orchestrators.hydrology import nested_storm_batch as batch

        plan = batch.prepare_batch(batch.batch_config(args, default_aeps=AEPS, default_year=IFD_BASELINE_YEAR))
        print(f"Nested storm batch {WRAPPER_VERSION} / ryan-tools {get_tools_version()}")
        print(batch.batch_summary(plan))
        if not args.write:
            print("Preview only: no requests or files written. Use --write for generation.")
            return 0
        success = batch.run_batch(plan)
        if success:
            logger.success("Completed batch: {}", plan.config.output)
        else:
            logger.error("Batch incomplete; inspect QA reports: {}", plan.config.output)
        return 0 if success else 1
    except Exception as exc:  # noqa: BLE001 - report failures at the CLI boundary
        print(f"Nested storm generation failed: {exc}", file=sys.stderr)
        return 1
    finally:
        if args.pause:
            input("Press Enter to exit...")


if __name__ == "__main__":
    raise SystemExit(main())
