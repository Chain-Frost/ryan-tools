"""Format a collected activity snapshot without reopening model or licence files."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path, PureWindowsPath
from urllib.parse import quote

from .activity_logs import (
    ActivityRecord,
    SimulationProgress,
    TlfInspection,
    deduplicate_starts,
    find_project_folder,
    tlf_status_for_record,
)
from .codemeter import (
    CodeMeterAllocation,
    CodeMeterLicenseDenial,
    CodeMeterSnapshot,
)


@dataclass(frozen=True, slots=True)
class SimulationReportRow:
    """One simulation with independently inspected TLF state."""

    user: str
    record: ActivityRecord
    inspection: TlfInspection
    status: str
    runtime_seconds: int | None = None
    progress: SimulationProgress | None = None


@dataclass(frozen=True, slots=True)
class CodeMeterProcessRow:
    """One active CodeMeter client process and its correlated simulation."""

    user: str
    process_id: int | None
    first_access: datetime | None
    last_access: datetime | None
    allocations: tuple[CodeMeterAllocation, ...]
    simulation: SimulationReportRow | None


@dataclass(frozen=True, slots=True)
class TuflowActivityReport:
    """Complete read-only TUFLOW and CodeMeter activity snapshot."""

    checked_at: datetime
    log_root: Path
    recent_hours: float
    starts: tuple[SimulationReportRow, ...]
    completions: tuple[SimulationReportRow, ...]
    codemeter: CodeMeterSnapshot | None
    codemeter_processes: tuple[CodeMeterProcessRow, ...]
    access_warnings: tuple[str, ...]
    workflow_warnings: tuple[str, ...]
    selection_summary: str = ""
    terminations: tuple[SimulationReportRow, ...] = ()


def _format_age(timestamp: datetime, *, now: datetime) -> str:
    minutes = max(0, int((now - timestamp).total_seconds())) // 60
    if minutes < 60:
        return f"{minutes}m"
    hours, remaining_minutes = divmod(minutes, 60)
    if hours < 48:
        return f"{hours}h {remaining_minutes:02d}m"
    days, remaining_hours = divmod(hours, 24)
    return f"{days}d {remaining_hours:02d}h"


def _format_runtime(runtime_seconds: int | None) -> str:
    if runtime_seconds is None:
        return "-"
    hours, remainder = divmod(runtime_seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    if hours:
        return f"{hours}h {minutes:02d}m {seconds:02d}s"
    if minutes:
        return f"{minutes}m {seconds:02d}s"
    return f"{seconds}s"


def _format_sim_hours(hours: float | None) -> str:
    return f"{hours:.3f}h" if hours is not None else "-"


def _format_sim_percent(percentage: float | None) -> str:
    return f"{percentage:.1f}%" if percentage is not None else "-"


def _file_link(path: Path | None, *, hyperlinks: bool) -> str:
    """Return an OSC 8 link to a Windows path, or its readable plain-text form."""
    if path is None:
        return "(not recorded)"
    display_path = str(path).replace("\x1b", "").replace("\r", "").replace("\n", "")
    if not hyperlinks:
        return display_path
    windows_path = PureWindowsPath(display_path)
    if not windows_path.is_absolute():
        return display_path
    prefix = "file:" if windows_path.drive.startswith("\\\\") else "file:///"
    uri = prefix + quote(windows_path.as_posix(), safe="/:")
    return f"\x1b]8;;{uri}\x1b\\{display_path}\x1b]8;;\x1b\\"


def _table(rows: Iterable[tuple[str, ...]], *, headers: tuple[str, ...]) -> list[str]:
    materialized = list(rows)
    widths = [len(header) for header in headers]
    for row in materialized:
        for index, value in enumerate(row):
            widths[index] = max(widths[index], len(value))

    def formatted(row: tuple[str, ...]) -> str:
        return "  ".join(value.ljust(widths[index]) for index, value in enumerate(row)).rstrip()

    return [
        formatted(headers),
        formatted(tuple("-" * width for width in widths)),
        *(formatted(row) for row in materialized),
    ]


def _local_naive(timestamp: datetime) -> datetime:
    if timestamp.tzinfo is None:
        return timestamp
    return timestamp.astimezone().replace(tzinfo=None)


def _recent_denials(
    denials: Iterable[CodeMeterLicenseDenial],
    *,
    since: datetime,
) -> list[CodeMeterLicenseDenial]:
    return [denial for denial in denials if _local_naive(denial.timestamp) >= since]


def _event_columns(row: SimulationReportRow, now: datetime, runtime: int | None) -> tuple[str, ...]:
    """Return the shared columns, preserving each event type's runtime source."""
    record = row.record
    return (
        row.user,
        record.timestamp.strftime("%Y-%m-%d %H:%M"),
        _format_age(record.timestamp, now=now),
        _format_runtime(runtime),
        record.machine,
        f"{record.licence_origin} {record.seat}".strip(),
        row.inspection.gpu_label,
        tlf_status_for_record(record, row.inspection),
    )


def render_activity_report(  # noqa: C901
    report: TuflowActivityReport, *, hyperlinks: bool = False
) -> str:
    """Render a console report without mutating external state."""
    lines = [
        "GPU labels use recorded TUFLOW -pu IDs, not NVIDIA/Windows indexes; names come from each model's HPC log.",
        f"TUFLOW user activity from: {report.log_root}",
        f"Checked: {report.checked_at:%Y-%m-%d %H:%M} (local time)",
        (
            f"Window: last {report.recent_hours:g} hours (maximum 168). Each simulation is assessed independently; "
            "another model's completion does not affect it."
        ),
        report.selection_summary,
    ]

    lines.extend(("", "SELECTED SIMULATION STARTS"))
    if report.starts:
        lines.extend(
            _table(
                (
                    (
                        row.status,
                        *_event_columns(row, report.checked_at, row.runtime_seconds),
                        _format_sim_hours(row.progress.model_time_hours if row.progress else None),
                        _format_sim_hours(row.progress.end_time_hours if row.progress else None),
                        _format_sim_percent(row.progress.percentage_complete if row.progress else None),
                        row.record.model,
                    )
                    for row in report.starts
                ),
                headers=(
                    "STATUS",
                    "USER",
                    "STARTED",
                    "AGE",
                    "RUNTIME",
                    "MACHINE",
                    "LICENCE",
                    "TUFLOW GPU (-pu)",
                    "TLF",
                    "SIM TIME",
                    "SIM END",
                    "PROGRESS",
                    "MODEL",
                ),
            )
        )
    else:
        lines.append("No simulation starts were recorded in this period.")

    lines.extend(("", "MATCHING SIMULATION COMPLETIONS"))
    if report.completions:
        lines.extend(
            _table(
                (
                    (
                        *_event_columns(
                            row,
                            report.checked_at,
                            row.record.runtime_seconds
                            if row.record.runtime_seconds is not None
                            else row.inspection.runtime_seconds,
                        ),
                        row.record.model,
                    )
                    for row in report.completions
                ),
                headers=(
                    "USER",
                    "FINISHED",
                    "AGE",
                    "RUNTIME",
                    "MACHINE",
                    "LICENCE",
                    "TUFLOW GPU (-pu)",
                    "TLF",
                    "MODEL",
                ),
            )
        )
    else:
        lines.append("No completions were recorded in this period.")

    lines.extend(("", "INTERRUPTED AND UNSTABLE SIMULATION TERMINATIONS"))
    if report.terminations:
        lines.extend(
            _table(
                (
                    (
                        row.status,
                        *_event_columns(row, report.checked_at, row.record.runtime_seconds),
                        row.record.model,
                    )
                    for row in report.terminations
                ),
                headers=(
                    "STATUS",
                    "USER",
                    "ENDED",
                    "AGE",
                    "RUNTIME",
                    "MACHINE",
                    "LICENCE",
                    "TUFLOW GPU (-pu)",
                    "TLF",
                    "MODEL",
                ),
            )
        )
    else:
        lines.append("No interrupted or unstable runs were recorded among the selected simulations.")

    if report.codemeter is not None:
        since = report.checked_at - timedelta(hours=report.recent_hours)
        denials = _recent_denials(report.codemeter.denials, since=since)
        lines.extend(("", f"RECENT CODEMETER LICENCE DENIALS (LAST {report.recent_hours:g} HOURS)"))
        if denials:
            product_names = {item.product_code: item.name for item in report.codemeter.products}
            lines.extend(
                _table(
                    (
                        (
                            _local_naive(denial.timestamp).strftime("%Y-%m-%d %H:%M:%S"),
                            denial.user,
                            str(denial.product_code),
                            product_names.get(denial.product_code, "UNKNOWN PRODUCT"),
                        )
                        for denial in denials
                    ),
                    headers=("TIME", "USER", "CODE", "LICENCE"),
                )
            )
        else:
            lines.append("No no-more-licences events were recorded in this period.")

    lines.extend(("", "PROJECT AND TUFLOW LOG PATHS"))
    path_rows = deduplicate_starts(
        (row.user, row.record) for row in (*report.starts, *report.completions, *report.terminations)
    )
    if path_rows:
        for index, (user, record) in enumerate(path_rows, start=1):
            project_folder = find_project_folder(record.tlf_path)
            lines.extend(
                (
                    f"[{index}] {user} — {record.model}",
                    f"    Project: {_file_link(project_folder, hyperlinks=hyperlinks)}",
                    f"    TLF:     {_file_link(record.tlf_path, hyperlinks=hyperlinks)}",
                )
            )
    else:
        lines.append("No referenced TUFLOW log paths were recorded in this period.")

    warnings = (*report.workflow_warnings, *report.access_warnings)
    if warnings:
        lines.extend(("", "WARNINGS"))
        lines.extend(f"WARNING: {warning}" for warning in warnings)
    lines.extend(("", "This report is read-only and is not proof that a TUFLOW process is still running."))

    lines.extend(("", "ACTIVE CODEMETER TUFLOW PROCESSES"))
    if report.codemeter_processes:
        process_rows: list[tuple[str, ...]] = []
        for process in report.codemeter_processes:
            simulation = process.simulation
            process_rows.append(
                (
                    process.user,
                    str(process.process_id or "-"),
                    process.first_access.strftime("%Y-%m-%d %H:%M:%S") if process.first_access else "-",
                    process.last_access.strftime("%Y-%m-%d %H:%M:%S") if process.last_access else "-",
                    simulation.inspection.gpu_label if simulation else "-",
                    simulation.status if simulation else "UNMATCHED",
                    _format_sim_hours(
                        simulation.progress.model_time_hours if simulation and simulation.progress else None
                    ),
                    _format_sim_hours(
                        simulation.progress.end_time_hours if simulation and simulation.progress else None
                    ),
                    _format_sim_percent(
                        simulation.progress.percentage_complete if simulation and simulation.progress else None
                    ),
                    simulation.record.model if simulation else "(no matching recent start)",
                    ", ".join(f"{item.product_code}:H{item.handle_id}" for item in process.allocations),
                )
            )
        lines.extend(
            _table(
                process_rows,
                headers=(
                    "USER",
                    "PID",
                    "FIRST ACCESS",
                    "LAST ACCESS",
                    "TUFLOW GPU (-pu)",
                    "TLF STATUS",
                    "SIM TIME",
                    "SIM END",
                    "PROGRESS",
                    "MODEL",
                    "LICENCE:HANDLE",
                ),
            )
        )
    else:
        lines.append("No active CodeMeter TUFLOW allocations were found.")

    lines.extend(("", "CODEMETER CURRENT LICENCE UTILISATION"))
    if report.codemeter is None:
        lines.append("CodeMeter data unavailable or disabled.")
    elif report.codemeter.products:
        lines.extend(
            _table(
                (
                    (
                        str(product.product_code),
                        product.name,
                        str(product.used),
                        str(product.total),
                        str(product.available),
                    )
                    for product in report.codemeter.products
                ),
                headers=("CODE", "LICENCE", "USED", "TOTAL", "AVAILABLE"),
            )
        )
    else:
        lines.append("No CodeMeter product quantities were found.")
    return "\n".join(lines)
