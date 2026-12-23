r"""Propose or audit 2D flow plot-output sections for an engineering trial.

Preview:
    py -3.14 place_2d_po.py --config "D:\TUFLOW_PARABURDOO\po_trial.toml" --no-pause

Audit manually drawn and proposed sections at selected native times:
    py -3.14 place_2d_po.py --audit --config "D:\TUFLOW_PARABURDOO\po_audit.toml" --no-pause

Use --write to create a new output bundle. Read the trial guide
at docs/TUFLOW_PO_PLACEMENT.md before using generated geometry in a model.
"""

from __future__ import annotations

from pathlib import Path

WRAPPER_VERSION = "2026-12-22.2"
CONFIG: Path | str | None = None
AUDIT = False
WRITE_OUTPUTS = False
PAUSE_ON_FINISH = False

import argparse
import sys
from collections import Counter
from collections.abc import Sequence

from fiona.errors import FionaError
from pyproj.exceptions import ProjError
from shapely.errors import ShapelyError

from ryan_library.functions.wrapper_utils import pause_console, print_wrapper_banner
from ryan_library.orchestrators.tuflow.po_audit import PoAuditReport, run_po_audit
from ryan_library.orchestrators.tuflow.po_placement import run_po_placement
from ryan_library.orchestrators.tuflow.po_placement_config import read_po_audit_config, read_po_config

WRAPPER_SOURCE = "TUFLOW-python/po_and_timeseries/place_2d_po.py"


def _arguments(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path, help="Placement or audit TOML with run inputs and criteria.")
    parser.add_argument(
        "--audit", action=argparse.BooleanOptionalAction, help="Audit supplied lines instead of proposing new lines."
    )
    parser.add_argument("--write", action=argparse.BooleanOptionalAction, help="Create a new output directory.")
    parser.add_argument("--no-pause", action="store_true", help="Return without waiting for input.")
    parser.add_argument("--version", action="version", version=WRAPPER_VERSION)
    return parser.parse_args(argv)


def _print_audit(report: PoAuditReport) -> int:
    counts = Counter(row.summary.status if row.summary is not None else "unresolved" for row in report.sections)
    print(
        f"Experimental PO audit: {counts['screened']} screened, {counts['review_required']} review required, "
        f"{counts['unresolved']} unresolved."
    )
    for row in report.sections:
        summary = row.summary
        identity = f"{row.source.role} {row.source.source.layer}/{row.line_id}"
        if summary is None or summary.representative is None:
            reason = row.reason or "insufficient hydraulic coverage"
            print(f"{identity}: unresolved ({reason}).")
            continue
        snapshot = summary.representative
        print(
            f"{identity}: representative time {snapshot.time_hours:.12g} h, {len(summary.sign_change_observations)} sign change(s)."
        )
        if summary.warnings:
            print("  Review: " + ", ".join(warning.replace("_", " ") for warning in summary.warnings))
    if report.output_directory is None:
        print("Preview complete. No files created.")
    else:
        print(f"Audit bundle: {report.output_directory}")
    return int(bool(counts["unresolved"]))


def _audit(config_path: Path, *, write: bool) -> int:
    config = read_po_audit_config(config_path)
    report = run_po_audit(
        config.xmdf,
        config.mesh,
        result_crs=config.result_crs,
        confirm_result_si=True,
        times_hours=config.times_hours,
        layers=config.layers,
        criteria=config.criteria,
        output_directory=config.output_directory if write else None,
    )
    return _print_audit(report)


def main(config_path: Path | str | None, *, write: bool, audit: bool = False) -> int:
    """Run the selected trial in preview or write mode and print its outcomes."""
    print_wrapper_banner(
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        wrapper_source=WRAPPER_SOURCE,
    )
    if config_path is None:
        print("Supply a trial TOML using --config or set CONFIG in the script.", file=sys.stderr)
        return 1
    try:
        if audit:
            return _audit(Path(config_path), write=write)
        config = read_po_config(Path(config_path))
        report = run_po_placement(config, write=write, wrapper_version=WRAPPER_VERSION)
    except (OSError, ValueError, FionaError, ProjError, ShapelyError) as error:
        operation = "audit" if audit else "placement"
        print(f"PO {operation} failed: {error}", file=sys.stderr)
        return 1

    counts = report.counts
    print(
        f"Engineering trial: {counts['accepted']} accepted geometry, "
        f"{counts['review_required']} review required, {counts['rejected']} rejected."
    )
    rejected = Counter(item.geometry.reason for item in report.results if item.geometry.outcome == "rejected")
    for reason, count in sorted(rejected.items()):
        print(f"Rejected ({count}): {reason.replace('_', ' ')}")
    warnings = Counter(warning for item in report.results for warning in item.geometry.warnings)
    for warning, count in sorted(warnings.items()):
        print(f"Review ({count}): {warning.replace('_', ' ')}")
    if report.manifest is not None:
        print(f"Trial bundle: {report.manifest.parent}")
        if counts["accepted"] or counts["review_required"]:
            print("After engineering review, use this reference in the selected model:")
            print(report.read_gis_po)
    else:
        print("Preview complete. No files created.")
    if counts["rejected"]:
        print("Some or all station geometries are unresolved.")
        return 1
    return 0


def cli(argv: Sequence[str] | None = None) -> int:
    """Resolve user-editable defaults and explicit command-line overrides."""
    args = _arguments(argv)
    status = main(
        args.config if args.config is not None else CONFIG,
        write=WRITE_OUTPUTS if args.write is None else args.write,
        audit=AUDIT if args.audit is None else args.audit,
    )
    print_wrapper_banner(
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        wrapper_source=WRAPPER_SOURCE,
        leading_blank_line=True,
    )
    if PAUSE_ON_FINISH and not args.no_pause:
        pause_console()
    return status


if __name__ == "__main__":
    raise SystemExit(cli())
