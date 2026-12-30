"""Process-boundary preview and summary helpers for TUFLOW reports and timeseries checks."""

import json
import sys
from argparse import ArgumentParser, BooleanOptionalAction
from collections.abc import Callable, Sequence
from contextlib import chdir, nullcontext, redirect_stdout
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from time import monotonic
from typing import TypedDict

from ..wrapper_utils import add_common_cli_arguments, add_export_mode_cli_argument
from .tuflow_common import CombinationRun


class QAOverrides(TypedDict, total=False):
    """Extra keywords used only by preview and machine-readable QA calls."""

    dry_run: bool
    run_details: CombinationRun


def input_roots(working: Path, paths: Sequence[Path]) -> list[Path]:
    """Anchor relative roots at the selected working directory in every execution mode."""
    return [(working / Path(path).expanduser()).absolute() for path in paths]


def add_preview_arguments(parser: ArgumentParser) -> None:
    """Expose explicit overrides for a copied wrapper's editable settings."""
    parser.add_argument(
        "--dry-run",
        action=BooleanOptionalAction,
        default=None,
        help="Discover matching files without reading result tables or writing reports.",
    )
    parser.add_argument(
        "--json",
        action=BooleanOptionalAction,
        default=None,
        help="Print a single JSON summary and disable banners, dashboards and pauses.",
    )


def qa_directories(
    working_directory: Path, configured_roots: Sequence[Path], override: Sequence[Path] | None
) -> tuple[Path, list[Path]]:
    """Anchor QA inputs before changing directory, preserving an explicitly empty selection."""
    working = Path(working_directory).expanduser().absolute()
    roots = override if override is not None else (configured_roots or (working,))
    return working, input_roots(working, roots)


def add_qa_arguments(parser: ArgumentParser) -> None:
    """Share location requirements, filters, input roots and output options across both QA checks."""
    add_common_cli_arguments(parser=parser)
    add_export_mode_cli_argument(parser=parser)
    add_preview_arguments(parser)
    parser.add_argument(
        "--required-po-locations",
        nargs="+",
        metavar="NAME",
        help="Require these locations in each selected PO CSV after filtering. An absent location fails the check.",
    )
    parser.add_argument(
        "--paths-to-process",
        nargs="+",
        type=Path,
        metavar="PATH",
        help="Input directory roots relative to the working directory.",
    )


def run_qa_preview_or_summary(
    run: Callable[[CombinationRun], bool],
    *,
    working_directory: Path,
    input_roots: list[Path],
    workflow: str,
    wrapper_version: str,
    dry_run: bool,
    json_summary: bool,
) -> int:
    """Run discovery or analysis and present their outcomes at the script boundary."""
    started = monotonic()
    details = CombinationRun()
    error: str | None = None
    try:
        if not working_directory.is_dir():
            msg = f"Working directory is missing or is not a directory: {working_directory}"
            raise NotADirectoryError(msg)
        with (
            nullcontext() if dry_run else chdir(working_directory),
            redirect_stdout(sys.stderr) if json_summary else nullcontext(),
        ):
            succeeded = run(details)
        code = 0 if succeeded else 1
        if not succeeded:
            error = "The workflow reported failed inputs or a missing required PO selection."
    except KeyboardInterrupt:
        code, error = 130, "Interrupted."
    except Exception as exc:  # noqa: BLE001 - script boundary provides a stable exit code
        code, error = 1, str(exc)
    if json_summary:
        print_summary(
            workflow,
            wrapper_version,
            dry_run,
            code,
            error,
            details,
            {"working_directory": str(working_directory), "input_roots": [str(path) for path in input_roots]},
            elapsed=monotonic() - started,
        )
    elif error is not None:
        print(error, file=sys.stderr)
    else:
        print(f"{details.discovered} matching input file(s).")
    return code


def print_summary(
    workflow: str,
    wrapper_version: str,
    dry_run: bool,
    exit_code: int,
    error: str | None,
    details: CombinationRun,
    effective: dict[str, object],
    *,
    elapsed: float,
) -> None:
    """Emit the same version, progress, outcome and path fields for each workflow."""
    try:
        library_version = version("ryan-tools")
    except PackageNotFoundError:
        library_version = None
    status = {130: "interrupted", 1: "failed"}.get(exit_code)
    if status is None:
        status = "preview" if dry_run else "exported" if details.outputs else "skipped"
    print(
        json.dumps(
            {
                "workflow": workflow,
                "wrapper_version": wrapper_version,
                "library_version": library_version,
                "dry_run": dry_run,
                "exit_code": exit_code,
                "status": status,
                "elapsed_seconds": round(elapsed, 3),
                "config": effective,
                "discovered": details.discovered if details.discovered is not None else details.progress.scheduled,
                "completed": details.progress.completed,
                "failed": details.progress.failed,
                "succeeded": details.progress.succeeded,
                "skipped": details.progress.skipped,
                "failed_inputs": [
                    {"path": str(path), "reason": reason} for path, reason in details.progress.failed_inputs[:20]
                ],
                "outputs": [str(path) for path in details.outputs],
                "error": error,
            }
        )
    )
