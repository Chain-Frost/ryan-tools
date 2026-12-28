"""Command line interface for the offline regional flow review workflow."""

import argparse
import json
import sys
from pathlib import Path

from ....orchestrators.hydrology.regional_flow_workflow import run_workflow


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", required=True, type=Path, help="standard catchment CSV")
    parser.add_argument("--output", required=True, type=Path, help="new, nonexistent output folder")
    parser.add_argument("--rffe-results", type=Path, help="reviewed RFFE interchange CSV (optional)")
    parser.add_argument("--allow-extrapolation", action="store_true", help="explicit review-only sample extrapolation")
    ns = parser.parse_args()
    try:
        counts = run_workflow(
            ns.inputs, ns.output, rffe_results=ns.rffe_results, allow_extrapolation=ns.allow_extrapolation
        )
    except (OSError, ValueError) as exc:
        print(f"Workflow failed: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(counts, indent=2))
    # A completed report may contain blocked rows: return 0 for valid report, not design acceptance.
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
