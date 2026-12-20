"""Compare the Flavell methods in a completed, offline regional-flow run."""

import argparse
import json
import sys
from pathlib import Path

from .comparison import run_comparison


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, required=True, help="completed PR #5 output directory")
    parser.add_argument("--output", type=Path, required=True, help="new output directory, outside the source run")
    args = parser.parse_args()
    try:
        counts = run_comparison(args.run, args.output)
    except (OSError, ValueError) as exc:
        print(f"Comparison failed: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(counts, sort_keys=True))
    return 0  # Report generation, not design approval.


if __name__ == "__main__":
    raise SystemExit(main())
