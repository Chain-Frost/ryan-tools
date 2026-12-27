"""Compare reviewed model and report CSV extracts and optionally write an editable Word table."""

import argparse
import csv
import json
from collections.abc import Sequence
from dataclasses import asdict
from pathlib import Path

from ..functions.report_reconciliation import reconcile, write_review


def main(argv: Sequence[str] | None = None) -> int:
    """Emit the complete JSON review. Return 0 for agreement, 1 for differences and 2 on input errors."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model_csv", type=Path, help="Reviewed model extract.")
    parser.add_argument("report_csv", type=Path, help="Independently prepared report extract.")
    parser.add_argument("--word", type=Path, help="New .docx path. Requires python-docx. Existing files are preserved.")
    parser.add_argument(
        "--unit-aware",
        action="store_true",
        help="Convert compatible report units only when case and quantity match; refuse unknown units.",
    )
    args = parser.parse_args(argv)
    try:
        findings = reconcile(args.model_csv, args.report_csv, unit_aware=args.unit_aware)
        if args.word is not None:
            write_review(findings, args.word)
    except (ValueError, OSError, ImportError, csv.Error) as error:
        parser.error(str(error))
    records = [asdict(row) for row in findings]
    if not args.unit_aware:
        for record in records:
            record.pop("unit_comparison")
    print(json.dumps(records, indent=2))
    return int(any(row.differences for row in findings))


if __name__ == "__main__":
    raise SystemExit(main())
