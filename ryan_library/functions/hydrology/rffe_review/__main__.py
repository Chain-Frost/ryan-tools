"""Command-line offline RFFE handoff validation and response normalization."""

import argparse
import csv
import json
import sys
from pathlib import Path

from .review import check_handoff, expected_payload, load_handoff, prepare_capture, run_review
from .transport_evidence import audit_transport


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    preflight = sub.add_parser("check-handoff", help="Validate PR #5 handoff; never submit")
    preflight.add_argument("--handoff", required=True, type=Path)
    prepare = sub.add_parser("prepare", help="Write local request and receipt templates; never submit")
    prepare.add_argument("--handoff", required=True, type=Path)
    prepare.add_argument("--output", required=True, type=Path)
    audit = sub.add_parser("audit-transport", help="Check a pristine prototype archive offline; never approve")
    audit.add_argument("--handoff", required=True, type=Path)
    audit.add_argument("--capture", required=True, type=Path)
    review = sub.add_parser("review", help="Normalize existing captured Ryan Tools responses offline")
    review.add_argument("--handoff", required=True, type=Path)
    review.add_argument("--capture", required=True, type=Path)
    review.add_argument("--output", required=True, type=Path)
    review.add_argument("--replay-raw", action="store_true", help="Reparse saved responses with the installed client")
    args = parser.parse_args()
    try:
        if args.command == "check-handoff":
            print(f"{check_handoff(args.handoff)} valid requests; no submissions made")
            return 0
        if args.command == "prepare":
            print(f"{prepare_capture(args.handoff, args.output)} requests prepared; no submissions made")
            return 0
        if args.command == "audit-transport":
            files = {
                name: (args.handoff / name).read_bytes()
                for name in ("input_catchments.csv", "rffe_request_manifest.csv", "catchments.csv")
            }
            requests, _ = load_handoff(files)
            outcomes = audit_transport(
                args.capture,
                files["input_catchments.csv"],
                {key: expected_payload(req) for key, req in requests.items()},
            )
            print(json.dumps(outcomes, sort_keys=True))
            return 0 if set(outcomes.values()) == {"captured_for_review"} else 2
        counts = run_review(args.handoff, args.capture, args.output, replay_raw=args.replay_raw)
        print(json.dumps(counts, sort_keys=True))
        return 0 if set(counts) == {"REVIEW_CANDIDATE"} else 2
    except (OSError, ValueError, KeyError, csv.Error, ImportError) as exc:
        print(f"RFFE review failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
