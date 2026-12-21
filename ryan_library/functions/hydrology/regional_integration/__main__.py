"""Run the first offline regional integration slice from a local JSON configuration."""

import argparse
import csv
import sys
from pathlib import Path

from ....orchestrators.hydrology.regional_hydrology_workflow import run_project


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--report-format", choices=("consolidated", "legacy"), default="consolidated")
    args = parser.parse_args()
    try:
        print(run_project(args.config, report_format=args.report_format))
    except (OSError, ValueError, csv.Error) as exc:
        print(f"Integration incomplete: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
