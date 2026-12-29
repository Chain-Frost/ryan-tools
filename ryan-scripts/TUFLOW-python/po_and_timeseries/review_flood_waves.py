"""Review arrival, peak lag and abrupt changes in one TUFLOW PO file. See --help."""

from pathlib import Path

WRAPPER_VERSION = "2026-12-22.3"
PO_FILE: Path | None = None
OUTPUT_JSON: Path | None = None  # New file only. Relative paths use the launch directory.
MEASUREMENT = "Flow"  # Exact PO measurement, case insensitive.
THRESHOLD: float | None = None  # Source units. Exceedance is strictly above this.
MAX_GAP_H: float | None = None  # Include allowance for timestamp rounding.
RATE_LIMIT: float | None = None  # Absolute change in source units per hour.
REFERENCE: str | None = None  # Exact location name for signed time differences.
CACHE_DIR: Path | None = None  # Opt in to reusable, private Parquet data. None keeps CSV-only operation.
MIN_REVERSALS: int | None = None  # Two means three consecutive rapid steps with alternating signs.
BASELINE_PO: Path | None = None  # Optional same event, time origin, window, datum and units.
END_LIMIT_M3S: float | None = None  # Set only for SI Flow/Q. Flags terminal flow of either sign.
REACHES: list[tuple[str, str]] = []  # Ordered upstream/downstream label pairs, with both limits below.
PEAK_LIMIT_M3S: float | None = None
VOLUME_LIMIT_M3: float | None = None
SIMILAR_WITHIN: float | None = None  # Compare all non-flat locations, in measurement units.
PAUSE_ON_FINISH = False

import argparse
import csv
import json
from typing import cast

from ryan_library.functions.file_publication import staged_new_output
from ryan_library.functions.wrapper_utils import pause_console, print_wrapper_banner
from ryan_library.orchestrators.tuflow.wave_review import WaveOptions, build_wave_report


def main() -> int:
    """Write a new JSON review for the selected PO measurement.

    Returns
    -------
    int
        Zero on success, 2 for a report with rejected stations or unmatched
        comparisons, or 1 for a handled input, calculation or file error.

    Raises
    ------
    SystemExit
        The argument parser handles help or rejects the command line.

    Notes
    -----
    See ``ryan_library.functions.tuflow.flood_wave.analyse_wave`` for timing
    and ``ryan_library.functions.tuflow.flow_comparison.discharge_summary``
    for signed volumes. Use consistent station identities and model clocks.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--po", type=Path, default=PO_FILE, required=PO_FILE is None)
    parser.add_argument("--output", type=Path, default=OUTPUT_JSON, required=OUTPUT_JSON is None)
    parser.add_argument("--measurement", default=MEASUREMENT)
    parser.add_argument("--threshold", type=float, default=THRESHOLD, required=THRESHOLD is None)
    parser.add_argument("--max-gap-h", type=float, default=MAX_GAP_H, required=MAX_GAP_H is None)
    parser.add_argument("--rate-limit", type=float, default=RATE_LIMIT, required=RATE_LIMIT is None)
    parser.add_argument("--reference", default=REFERENCE)
    baseline = parser.add_mutually_exclusive_group()
    baseline.add_argument(
        "--baseline-po", type=Path, default=BASELINE_PO, help="Reference revision with matching model clock and event"
    )
    baseline.add_argument("--no-baseline", action="store_const", const=None, dest="baseline_po")
    parser.add_argument(
        "--end-limit-m3s", type=float, default=END_LIMIT_M3S, help="Enable SI flow volumes and absolute end-flow check"
    )
    parser.add_argument(
        "--reach",
        nargs=2,
        action="append",
        metavar=("UPSTREAM", "DOWNSTREAM"),
        help="Declare an ordered flow pair. Repeat for more pairs.",
    )
    parser.add_argument("--peak-limit-m3s", type=float, default=PEAK_LIMIT_M3S)
    parser.add_argument("--volume-limit-m3", type=float, default=VOLUME_LIMIT_M3)
    parser.add_argument(
        "--similar-within",
        type=float,
        default=SIMILAR_WITHIN,
        help="Check all station pairs within this absolute tolerance",
    )
    cache = parser.add_mutually_exclusive_group()
    cache.add_argument("--cache-dir", type=Path, default=CACHE_DIR, help="Opt in to a private parsed PO cache")
    cache.add_argument("--no-cache", action="store_const", const=None, dest="cache_dir", help="Read CSV directly")
    screening = parser.add_mutually_exclusive_group()
    screening.add_argument(
        "--min-reversals",
        type=int,
        default=MIN_REVERSALS,
        help="Minimum consecutive reversals of rapid slopes (at least 2)",
    )
    screening.add_argument("--no-oscillations", action="store_const", const=None, dest="min_reversals")
    parser.add_argument("--pause", action=argparse.BooleanOptionalAction, default=PAUSE_ON_FINISH)
    args = parser.parse_args()
    print_wrapper_banner(
        wrapper_source="TUFLOW-python/po_and_timeseries/review_flood_waves.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
    )
    try:
        if args.cache_dir is not None and args.cache_dir.absolute() == args.output.absolute():
            msg = "Cache directory and output file must be different"
            raise ValueError(msg)
        options = WaveOptions(
            po=args.po,
            measurement=args.measurement,
            threshold=args.threshold,
            max_gap_h=args.max_gap_h,
            rate_limit=args.rate_limit,
            reference=args.reference,
            cache_dir=args.cache_dir,
            min_reversals=args.min_reversals,
            baseline_po=args.baseline_po,
            end_limit_m3s=args.end_limit_m3s,
            reaches=tuple((a, b) for a, b in (args.reach if args.reach is not None else REACHES)),
            peak_limit_m3s=args.peak_limit_m3s,
            volume_limit_m3=args.volume_limit_m3,
            similar_within=args.similar_within,
        )
        result = build_wave_report(options)
        report = {"wrapper_version": WRAPPER_VERSION, **result.report}
        receipt = cast("dict[str, str | None] | None", report["cache"])
        if receipt is not None:
            print("PO cache", receipt["status"], receipt["reason"] or "")
        content = json.dumps(report, indent=2, allow_nan=False)
        with staged_new_output(args.output) as stage, stage.open("x", encoding="utf-8") as stream:
            stream.write(content + "\n")
        print(
            f"{result.locations} stations, {result.rejected} rejected, {result.unmatched} unmatched or invalid comparisons. Review {args.output}"
        )
        return 2 if result.rejected or result.unmatched else 0
    except (ValueError, OSError, csv.Error, OverflowError) as exc:
        print(f"Flood wave review failed: {exc}")
        return 1
    finally:
        if args.pause:
            pause_console()


if __name__ == "__main__":
    raise SystemExit(main())
