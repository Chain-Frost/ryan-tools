"""Shared per-file QA classification and dashboard presentation."""

from pathlib import Path

from loguru import logger

from ...functions.live_dashboard import WorkflowColumn, WorkflowStatus
from ...functions.tuflow.po_timeseries_checks import MALFORMED_INPUT_STATUSES, describe_invalid_input

_NO_DATA_STATUSES: frozenset[str] = frozenset({"NO_DATA"})


QA_DASHBOARD_COLUMNS: tuple[WorkflowColumn, ...] = (
    WorkflowColumn(header="#", source="index", justify="right", no_wrap=True),
    WorkflowColumn(header="State", source="status", no_wrap=True),
    WorkflowColumn(header="Duration", source="duration", no_wrap=True),
    WorkflowColumn(header="CSV file", source="label", no_wrap=True, overflow="ellipsis"),
    WorkflowColumn(header="Detail", source="detail", no_wrap=True, overflow="ellipsis"),
)


def file_detail(*, rows: list[dict[str, object]], file_path: Path, status: WorkflowStatus) -> str:
    """Format file-level dashboard detail and log the full path on failure."""
    if status == "FAIL":
        reason = describe_invalid_input(rows)
        if any(row.get("status") == "MISSING_LOCATION" for row in rows):
            logger.error("Incomplete PO coverage {}: {}", file_path, reason)
        else:
            logger.error("Malformed CSV input {}: {}", file_path, reason)
        return f"Invalid: {reason}"
    return f"{len(rows)} diagnostic/result row(s)"


def file_outcome(rows: list[dict[str, object]]) -> WorkflowStatus:
    """Separate parser failures from successful QA findings and valid empty inputs."""
    if not rows:
        return "SKIP"
    if any(row.get("input_health") == "INVALID" for row in rows):
        return "FAIL"
    statuses = {str(row.get("status", "")) for row in rows}
    if statuses & MALFORMED_INPUT_STATUSES:
        return "FAIL"
    if statuses <= _NO_DATA_STATUSES:
        return "SKIP"
    return "OK"
