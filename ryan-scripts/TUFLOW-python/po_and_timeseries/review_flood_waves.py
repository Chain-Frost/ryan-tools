"""Review arrival, peak lag and abrupt changes in one TUFLOW PO file. See --help."""

from pathlib import Path

WRAPPER_VERSION = "2026-12-22.2"
PO_FILE: Path | None = None
OUTPUT_JSON: Path | None = None  # New file only. Relative paths use the launch directory.
MEASUREMENT = "Flow"  # Exact PO measurement, case insensitive.
THRESHOLD: float | None = None  # Source units. Exceedance is strictly above this.
MAX_GAP_H: float | None = None  # Include allowance for timestamp rounding.
RATE_LIMIT: float | None = None  # Absolute change in source units per hour.
REFERENCE: str | None = None  # Exact location name for signed time differences.
CACHE_DIR: Path | None = None  # Opt in to reusable, private Parquet data. None keeps CSV-only operation.
MIN_REVERSALS: int | None = None  # Two means three consecutive rapid steps with alternating signs.
PAUSE_ON_FINISH = False

import argparse
import csv
import json
from dataclasses import asdict

from ryan_library.functions.file_publication import staged_new_output
from ryan_library.functions.tuflow.flood_wave import review_po_wave_report
from ryan_library.functions.wrapper_utils import pause_console, print_wrapper_banner


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--po", type=Path, default=PO_FILE, required=PO_FILE is None)
    parser.add_argument("--output", type=Path, default=OUTPUT_JSON, required=OUTPUT_JSON is None)
    parser.add_argument("--measurement", default=MEASUREMENT)
    parser.add_argument("--threshold", type=float, default=THRESHOLD, required=THRESHOLD is None)
    parser.add_argument("--max-gap-h", type=float, default=MAX_GAP_H, required=MAX_GAP_H is None)
    parser.add_argument("--rate-limit", type=float, default=RATE_LIMIT, required=RATE_LIMIT is None)
    parser.add_argument("--reference", default=REFERENCE)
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
        review = review_po_wave_report(
            args.po,
            measurement=args.measurement,
            threshold=args.threshold,
            max_gap_h=args.max_gap_h,
            rate_limit=args.rate_limit,
            reference=args.reference,
            cache_dir=args.cache_dir,
            min_reversals=args.min_reversals,
        )
        stations = review.stations
        if review.cache is not None:
            print("PO cache", review.cache["status"], review.cache["reason"] or "")
        rejected = sum(item.error is not None for item in stations)
        report = {
            "wrapper_version": WRAPPER_VERSION,
            "source": str(args.po.absolute()),
            "measurement": args.measurement,
            "threshold": args.threshold,
            "max_gap_h": args.max_gap_h,
            "rate_limit": args.rate_limit,
            "reference": args.reference,
            "min_reversals": args.min_reversals,
            "cache": review.cache,
            "rejected": rejected,
            "stations": [asdict(item) for item in stations],
        }
        content = json.dumps(report, indent=2, allow_nan=False)
        with staged_new_output(args.output) as stage, stage.open("x", encoding="utf-8") as stream:
            stream.write(content + "\n")
        print(f"{len(stations)} stations, {rejected} rejected. Review {args.output}")
        return 2 if rejected else 0
    except (ValueError, OSError, csv.Error) as exc:
        print(f"Flood wave review failed: {exc}")
        return 1
    finally:
        if args.pause:
            pause_console()


if __name__ == "__main__":
    raise SystemExit(main())
