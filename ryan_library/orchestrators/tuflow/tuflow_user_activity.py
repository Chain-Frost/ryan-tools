"""Coordinate recent TUFLOW activity, TLF inspection, and CodeMeter usage reporting."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime, timedelta
from pathlib import Path, PureWindowsPath

from ...functions.tuflow.activity_logs import (
    LICENCE_PATTERN,
    NAMED_EVENT_PATTERN,
    QUOTED_TLF_PATTERN,
    RUNTIME_PATTERN,
    TERMINATION_PATTERN,
    TIMESTAMP_FORMAT,
    TIMESTAMP_PATTERN,
    ActivityRecord,
    SimulationProgress,
    TlfInspection,
    UserActivity,
    collect_user_activity,
    find_project_folder,
    inspect_tlf,
    parse_activity_line,
    read_simulation_progress,
    read_user_activity,
    simulation_status,
    tlf_status_for_record,
)
from ...functions.tuflow.activity_logs import deduplicate_starts as _deduplicate_starts
from ...functions.tuflow.activity_report import (
    CodeMeterProcessRow,
    SimulationReportRow,
    TuflowActivityReport,
    render_activity_report,
)
from ...functions.tuflow.codemeter import (
    CodeMeterAllocation,
    CodeMeterSnapshot,
    fetch_codemeter_snapshot,
)

__all__ = [
    "LICENCE_PATTERN",
    "MAX_RECENT_HOURS",
    "NAMED_EVENT_PATTERN",
    "QUOTED_TLF_PATTERN",
    "RUNTIME_PATTERN",
    "TERMINATION_PATTERN",
    "TIMESTAMP_FORMAT",
    "TIMESTAMP_PATTERN",
    "ActivityRecord",
    "CodeMeterProcessRow",
    "SimulationProgress",
    "SimulationReportRow",
    "TlfInspection",
    "TuflowActivityReport",
    "UserActivity",
    "build_activity_report",
    "collect_user_activity",
    "find_project_folder",
    "inspect_tlf",
    "parse_activity_line",
    "read_simulation_progress",
    "read_user_activity",
    "render_activity_report",
    "simulation_status",
    "tlf_status_for_record",
]

MAX_RECENT_HOURS = 7 * 24


def _deduplicate_completions(entries: Iterable[tuple[str, ActivityRecord]]) -> list[tuple[str, ActivityRecord]]:
    unique: dict[tuple[str, ...], tuple[str, ActivityRecord]] = {}
    for user, record in entries:
        path_or_model = str(record.tlf_path).casefold() if record.tlf_path is not None else record.model.casefold()
        key = (
            user.casefold(),
            record.timestamp.isoformat(),
            record.machine.casefold(),
            record.licence_origin,
            record.seat,
            path_or_model,
        )
        unique[key] = (user, record)
    return sorted(unique.values(), key=lambda item: item[1].timestamp, reverse=True)


def _normalise_user(value: str) -> str:
    return value.rsplit("\\", maxsplit=1)[-1].casefold()


def _start_distance_seconds(row: SimulationReportRow, timestamp: datetime) -> float:
    return abs((row.record.timestamp - timestamp).total_seconds())


def _group_codemeter_processes(
    allocations: Iterable[CodeMeterAllocation],
    *,
    starts: tuple[SimulationReportRow, ...],
) -> tuple[CodeMeterProcessRow, ...]:
    grouped: dict[tuple[str, int | None], list[CodeMeterAllocation]] = {}
    for allocation in allocations:
        grouped.setdefault((_normalise_user(allocation.user), allocation.process_id), []).append(allocation)

    rows: list[CodeMeterProcessRow] = []
    used_simulations: set[tuple[str, str, datetime]] = set()
    for (normalized_user, process_id), process_allocations in grouped.items():
        first_values = [item.first_access for item in process_allocations if item.first_access is not None]
        last_values = [item.last_access for item in process_allocations if item.last_access is not None]
        first_access = min(first_values) if first_values else None
        candidates = [row for row in starts if _normalise_user(row.user) == normalized_user]
        if first_access is not None:
            reference_time: datetime = first_access
            candidates.sort(key=lambda row: _start_distance_seconds(row, reference_time))
            candidates = [row for row in candidates if _start_distance_seconds(row, reference_time) <= 10 * 60]
        match = None
        for candidate in candidates:
            identity = (
                candidate.user.casefold(),
                str(candidate.record.tlf_path).casefold(),
                candidate.record.timestamp,
            )
            if identity not in used_simulations:
                match = candidate
                used_simulations.add(identity)
                break
        rows.append(
            CodeMeterProcessRow(
                user=process_allocations[0].user,
                process_id=process_id,
                first_access=first_access,
                last_access=max(last_values) if last_values else None,
                allocations=tuple(sorted(process_allocations, key=lambda item: item.product_code)),
                simulation=match,
            )
        )
    return tuple(sorted(rows, key=lambda row: row.first_access or datetime.min, reverse=True))


def build_activity_report(  # noqa: C901 - selection, matching and TLF inspection
    *,
    log_root: Path,
    recent_hours: float,
    codemeter_url: str | None,
    codemeter_timeout_seconds: float = 5.0,
    all_history: bool = False,
) -> TuflowActivityReport:
    """Show active simulations and their two predecessors, without tracking history."""
    if recent_hours <= 0 or recent_hours > MAX_RECENT_HOURS:
        msg = f"recent_hours must be greater than zero and no more than {MAX_RECENT_HOURS}"
        raise ValueError(msg)
    absolute_log_root = log_root.absolute()
    if not absolute_log_root.is_dir():
        msg = f"TUFLOW log folder does not exist: {absolute_log_root}"
        raise FileNotFoundError(msg)

    checked_at = datetime.now()
    activity_since = checked_at - timedelta(hours=recent_hours)
    # The last seven days are available for an active simulation which started
    # before the requested window, and for the two starts preceding that run.
    activities = collect_user_activity(absolute_log_root, activity_since=checked_at - timedelta(hours=MAX_RECENT_HOURS))
    all_starts = _deduplicate_starts(
        (activity.user, record) for activity in activities for record in activity.recent_starts
    )
    all_completions = _deduplicate_completions(
        (activity.user, record) for activity in activities for record in activity.recent_completions
    )
    all_terminations = _deduplicate_completions(
        (activity.user, record) for activity in activities for record in activity.recent_terminations
    )
    recent_starts = [(user, record) for user, record in all_starts if record.timestamp >= activity_since]

    workflow_warnings: list[str] = []
    codemeter: CodeMeterSnapshot | None = None
    if codemeter_url:
        try:
            codemeter = fetch_codemeter_snapshot(base_url=codemeter_url, timeout_seconds=codemeter_timeout_seconds)
            workflow_warnings.extend(codemeter.warnings)
        except OSError as exc:
            workflow_warnings.append(f"CodeMeter WebAdmin is unavailable at {codemeter_url}: {exc}")

    inspection_cache: dict[str, TlfInspection] = {}

    def inspection_for(record: ActivityRecord) -> TlfInspection:
        if record.tlf_path is None:
            return TlfInspection(status="NO TLF PATH")
        key = str(record.tlf_path).casefold()
        if key not in inspection_cache:
            inspection_cache[key] = inspect_tlf(record.tlf_path)
        return inspection_cache[key]

    # Completed, interrupted, and unstable runs are all terminal. Never
    # regard an incomplete TLF belonging to any of them as evidence of
    # an ongoing simulation.
    closed_start_keys = {
        (user.casefold(), record.started_at, str(record.tlf_path).casefold())
        for user, record in (*all_completions, *all_terminations)
        if record.started_at is not None
    }
    active_starts: list[ActivityRecord] = []
    if codemeter is not None and codemeter.allocations:
        # Match CodeMeter against all available starts BEFORE opening TLFs.
        # Older concurrent runs must not disappear just because they are older
        # than the default 24-hour reporting window.
        preliminary_rows = tuple(
            SimulationReportRow(
                user=user,
                record=record,
                inspection=TlfInspection(status="NOT INSPECTED"),
                status="UNKNOWN",
            )
            for user, record in all_starts
            if (user.casefold(), record.timestamp, str(record.tlf_path).casefold()) not in closed_start_keys
        )
        processes = _group_codemeter_processes(codemeter.allocations, starts=preliminary_rows)
        active_starts = [row.simulation.record for row in processes if row.simulation is not None]
    elif codemeter is None:
        # CodeMeter is unavailable/disabled: search the retained seven-day
        # history, not just --recent-hours. Skip runs whose completion was
        # recorded in the global log; avoid inspecting all completed TLFs.
        active_starts = [
            record
            for user, record in all_starts
            if (user.casefold(), record.timestamp, str(record.tlf_path).casefold()) not in closed_start_keys
            and simulation_status(record, inspection_for(record)) == "POSSIBLY RUNNING"
        ]

    if all_history:
        selected_starts = recent_starts
        reason = f"All starts from the requested {recent_hours:g}-hour window"
    elif active_starts:
        oldest_start = min(record.timestamp for record in active_starts)
        relevant_count = sum(1 for _, record in all_starts if record.timestamp >= oldest_start)
        selected_starts = all_starts[: relevant_count + 2]
        reason = "Every start since the oldest active/possibly running run, plus two earlier starts"
    else:
        selected_starts = recent_starts[:3]
        reason = "Three latest starts; no active simulation was matched"

    selected_keys = {
        (user.casefold(), record.timestamp, str(record.tlf_path).casefold()) for user, record in selected_starts
    }
    # Match terminal records by their recorded start, not merely by TLF
    # path (which can be reused by a subsequent simulation).
    if all_history:
        selected_completions = [
            (user, record) for user, record in all_completions if record.timestamp >= activity_since
        ]
        selected_terminations = [
            (user, record) for user, record in all_terminations if record.timestamp >= activity_since
        ]
    else:
        selected_completions = [
            (user, record)
            for user, record in all_completions
            if record.started_at is not None
            and (user.casefold(), record.started_at, str(record.tlf_path).casefold()) in selected_keys
        ]
        selected_terminations = [
            (user, record)
            for user, record in all_terminations
            if record.started_at is not None
            and (user.casefold(), record.started_at, str(record.tlf_path).casefold()) in selected_keys
        ]
    # Global completion events carry the observed runtime and the paired
    # start timestamp. Prefer that measurement over a TLF path that may be
    # reused by a later simulation.
    completion_by_start = {
        (user.casefold(), record.started_at, str(record.tlf_path).casefold()): record
        for user, record in all_completions
        if record.started_at is not None
    }
    termination_by_start = {
        (user.casefold(), record.started_at, str(record.tlf_path).casefold()): record
        for user, record in all_terminations
        if record.started_at is not None
    }

    # A reused TLF path may represent several historic starts without
    # terminal records. The companion TSF belongs only to the newest viable
    # start, not all earlier entries pointing at the same physical log.
    latest_progress_by_tlf: dict[str, ActivityRecord] = {}
    for active_record in active_starts:
        if active_record.tlf_path is None:
            continue
        key = PureWindowsPath(str(active_record.tlf_path)).as_posix().casefold()
        current = latest_progress_by_tlf.get(key)
        if current is None or active_record.timestamp > current.timestamp:
            latest_progress_by_tlf[key] = active_record
    active_records = set(latest_progress_by_tlf.values())

    def start_row(user: str, record: ActivityRecord) -> SimulationReportRow:
        inspection = inspection_for(record)
        completion = completion_by_start.get((user.casefold(), record.timestamp, str(record.tlf_path).casefold()))
        termination = termination_by_start.get((user.casefold(), record.timestamp, str(record.tlf_path).casefold()))
        status = (
            termination.event
            if termination is not None
            else ("COMPLETED" if completion is not None else simulation_status(record, inspection))
        )
        runtime_seconds = None
        if termination is not None:
            runtime_seconds = termination.runtime_seconds
        elif status == "COMPLETED":
            if completion is not None and completion.runtime_seconds is not None:
                runtime_seconds = completion.runtime_seconds
            elif tlf_status_for_record(record, inspection) == "COMPLETE":
                runtime_seconds = inspection.runtime_seconds
        progress = (
            read_simulation_progress(record)
            if record in active_records and status not in {"COMPLETED", "INTERRUPTED", "UNSTABLE"}
            else None
        )
        return SimulationReportRow(
            user=user,
            record=record,
            inspection=inspection,
            status=status,
            runtime_seconds=runtime_seconds,
            progress=progress,
        )

    start_rows = tuple(start_row(user, record) for user, record in selected_starts)
    completion_rows = tuple(
        SimulationReportRow(user=user, record=record, inspection=inspection_for(record), status="COMPLETED")
        for user, record in selected_completions
    )
    termination_rows = tuple(
        SimulationReportRow(user=user, record=record, inspection=inspection_for(record), status=record.event)
        for user, record in selected_terminations
    )
    codemeter_processes: tuple[CodeMeterProcessRow, ...] = ()
    if codemeter is not None:
        # Preserve the same eligibility as the preliminary CodeMeter match.
        # The displayed start rows also contain failed and completed runs for
        # context; they must not steal an allocation from a surviving run.
        eligible_starts = tuple(
            row
            for row in start_rows
            if (row.user.casefold(), row.record.timestamp, str(row.record.tlf_path).casefold()) not in closed_start_keys
        )
        codemeter_processes = _group_codemeter_processes(codemeter.allocations, starts=eligible_starts)

    access_warnings = tuple(f"{activity.user}: {activity.error}" for activity in activities if activity.error)
    summary = (
        f"{reason}. Displaying {len(start_rows)} start(s) and "
        f"{len(completion_rows)} matching completion(s), "
        f"{len(termination_rows)} interruption/instability termination(s). "
        "Use --all-history to show all records within --recent-hours."
    )
    return TuflowActivityReport(
        checked_at=checked_at,
        log_root=absolute_log_root,
        recent_hours=recent_hours,
        starts=start_rows,
        completions=completion_rows,
        codemeter=codemeter,
        codemeter_processes=codemeter_processes,
        access_warnings=access_warnings,
        workflow_warnings=tuple(workflow_warnings),
        selection_summary=summary,
        terminations=termination_rows,
    )
