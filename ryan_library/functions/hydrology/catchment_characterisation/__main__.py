"""Export reviewed inputs or a held-inclusive report from a sealed native run."""

import argparse
from pathlib import Path

from . import export_reviewed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True, type=Path)
    parser.add_argument("--review", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument(
        "--allow-synthetic",
        action="store_true",
        help="Offline fixture tests only; never send synthetic data to services",
    )
    parser.add_argument(
        "--include-held",
        action="store_true",
        help="Retain unreviewed or blocked IDs with blank calculation inputs for offline reporting",
    )
    args = parser.parse_args()
    count = export_reviewed(
        args.run, args.review, args.output, allow_synthetic=args.allow_synthetic, include_held=args.include_held
    )
    label = "reporting rows (may include engineering holds)" if args.include_held else "reviewed catchment(s)"
    print(f"Exported {count} {label}")


if __name__ == "__main__":
    main()
