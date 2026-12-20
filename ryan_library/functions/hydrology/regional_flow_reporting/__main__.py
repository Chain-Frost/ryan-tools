"""Command-line entry point for the read-only report."""

import argparse
import csv
import sys
from pathlib import Path

from .excel import export


def main() -> int:
    parser = argparse.ArgumentParser(description="Export a verified regional-flow artifact snapshot to XLSX.")
    parser.add_argument("--source", type=Path, required=True, help="Completed PR #5 run directory")
    parser.add_argument("--comparison", type=Path, help="Optional completed PR #19 comparison")
    parser.add_argument("--output", type=Path, required=True, help="New output directory (parent must exist)")
    parser.add_argument("--data-dictionary", action="store_true", help="Include Ryan Tools column definitions")
    args = parser.parse_args()
    try:
        print(export(args.source, args.output, args.comparison, data_dictionary=args.data_dictionary))
    except (OSError, ValueError, csv.Error) as exc:
        print(f"REPORT NOT COMPLETED: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
