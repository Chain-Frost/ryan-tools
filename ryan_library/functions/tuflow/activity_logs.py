"""Read TUFLOW licence logs, inspect TLF files and interpret TSF progress."""

from __future__ import annotations

import math
import re
from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from itertools import islice
from pathlib import Path, PureWindowsPath
from typing import Any

from ..parse_tlf import get_log_lines, is_complete_tlf, search_for_completion, search_from_top
from .gpu_devices import recorded_gpu_label, recorded_gpu_names

TIMESTAMP_FORMAT = "%Y-%b-%d %H:%M"
TIMESTAMP_PATTERN = re.compile(r"^(?P<timestamp>\d{4}-[A-Za-z]{3}-\d{2}\s+\d{2}:\d{2})")
LICENCE_PATTERN = re.compile(
    r"\b(?:Don:\s+(?P<donation>\S+)\s+)?"
    r"(?P<origin>LOC|NWK|HalcS|HalcN|XP|TUT)\s*"
    r"(?P<seat>\d+\s*/\s*\d+)?\s+(?P<machine>\S+)\s+Build:",
    re.IGNORECASE,
)
NAMED_EVENT_PATTERN = re.compile(r"\b(?P<event>Started|Finished|Interrupted|UNSTABLE):\s*(?P<model>\S+)", re.IGNORECASE)
TERMINATION_PATTERN = re.compile(r"\b(?P<event>Interrupted|UNSTABLE)\b", re.IGNORECASE)
RUNTIME_PATTERN = re.compile(r"\bTot:\s+(?P<hours>\d+):(?P<minutes>\d{2}):(?P<seconds>\d{2})\s+CT\b")
QUOTED_TLF_PATTERN = re.compile(r'"(?P<path>[^"]+\.tlf)"\s*$', re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class ActivityRecord:
    """One parsed TUFLOW global licence-log record."""

    timestamp: datetime
    event: str
    donation: str
    machine: str
    seat: str
    model: str
    runtime_seconds: int | None
    tlf_path: Path | None
    source: Path
    licence_origin: str = "LOC"
    started_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class UserActivity:
    """Recent simulation activity for one user directory."""

    user: str
    recent_starts: tuple[ActivityRecord, ...] = ()
    recent_completions: tuple[ActivityRecord, ...] = ()
    recent_terminations: tuple[ActivityRecord, ...] = ()
    error: str = ""


@dataclass(frozen=True, slots=True)
class TlfInspection:
    """Completion and hardware details read from one referenced TLF."""

    status: str
    gpu_device_ids: str = "-"
    runtime_seconds: int | None = None
    modified_at: datetime | None = None
    gpu_names: dict[int, str] = field(default_factory=dict[int, str])

    @property
    def gpu_label(self) -> str:
        """Selected devices in this simulation's recorded TUFLOW numbering."""
        return recorded_gpu_label(self.gpu_device_ids, self.gpu_names)


@dataclass(frozen=True, slots=True)
class SimulationProgress:
    """Last reported simulated time, end time and progress from the TSF."""

    model_time_hours: float
    end_time_hours: float
    percentage_complete: float | None = None


def parse_activity_line(line: str, *, source: Path) -> ActivityRecord | None:
    """Parse one global TUFLOW licence-log line."""
    timestamp_match = TIMESTAMP_PATTERN.match(line)
    licence_match = LICENCE_PATTERN.search(line)
    if timestamp_match is None or licence_match is None:
        return None
    try:
        timestamp = datetime.strptime(timestamp_match.group("timestamp"), TIMESTAMP_FORMAT)
    except ValueError:
        return None

    named_event = NAMED_EVENT_PATTERN.search(line)
    terminal_marker = TERMINATION_PATTERN.search(line)
    if named_event is not None:
        event = named_event.group("event").upper()
        model = named_event.group("model")
    elif terminal_marker is not None:
        # Some builds omit the model-name separator or the optional timing.
        # Keep the termination event and recover the name from its start.
        event = terminal_marker.group("event").upper()
        model = "(not recorded by this TUFLOW build)"
    elif " Ini:" in line and " Tot:" in line:
        event = "FINISHED"
        model = "(not recorded by this TUFLOW build)"
    else:
        event = "ACTIVITY"
        model = "(not recorded)"

    runtime_match = RUNTIME_PATTERN.search(line)
    runtime_seconds = None
    if runtime_match is not None:
        runtime_seconds = (
            int(runtime_match.group("hours")) * 3600
            + int(runtime_match.group("minutes")) * 60
            + int(runtime_match.group("seconds"))
        )
    path_match = QUOTED_TLF_PATTERN.search(line)
    return ActivityRecord(
        timestamp=timestamp,
        event=event,
        donation=licence_match.group("donation") or "-",
        machine=licence_match.group("machine"),
        seat=(licence_match.group("seat") or "-").replace(" ", ""),
        model=model,
        runtime_seconds=runtime_seconds,
        tlf_path=Path(path_match.group("path")) if path_match is not None else None,
        source=source,
        licence_origin=licence_match.group("origin").upper(),
    )


def read_user_activity(user_directory: Path, *, activity_since: datetime) -> UserActivity:  # noqa: C901
    """Read recent starts and completions from one global-log user folder."""
    recent_starts: list[ActivityRecord] = []
    recent_completions: list[ActivityRecord] = []
    recent_terminations: list[ActivityRecord] = []
    errors: list[str] = []
    try:
        log_files = sorted(user_directory.glob("*.log"), key=lambda path: path.name.casefold())
    except OSError as exc:
        return UserActivity(user=user_directory.name, error=str(exc))
    if not log_files:
        return UserActivity(user=user_directory.name, error="No .log files found")

    for log_file in log_files:
        active_by_seat: dict[tuple[str, str, str, str], ActivityRecord] = {}
        try:
            with log_file.open("r", encoding="utf-8", errors="replace") as stream:
                for line in stream:
                    record = parse_activity_line(line, source=log_file)
                    if record is None:
                        continue
                    seat_key = (record.donation, record.machine, record.licence_origin, record.seat)
                    if record.event == "STARTED":
                        active_by_seat[seat_key] = record
                        if record.timestamp >= activity_since:
                            recent_starts.append(record)
                    elif record.event in {"FINISHED", "INTERRUPTED", "UNSTABLE"}:
                        matching_start = active_by_seat.pop(seat_key, None)
                        if matching_start is not None:
                            record = replace(
                                record,
                                started_at=matching_start.timestamp,
                                model=(
                                    matching_start.model if record.model.startswith("(not recorded") else record.model
                                ),
                                tlf_path=record.tlf_path or matching_start.tlf_path,
                            )
                        if record.timestamp >= activity_since:
                            if record.event == "FINISHED":
                                recent_completions.append(record)
                            else:
                                recent_terminations.append(record)
        except OSError as exc:
            errors.append(f"{log_file.name}: {exc}")

    return UserActivity(
        user=user_directory.name,
        recent_starts=tuple(sorted(recent_starts, key=lambda record: record.timestamp, reverse=True)),
        recent_completions=tuple(sorted(recent_completions, key=lambda record: record.timestamp, reverse=True)),
        recent_terminations=tuple(sorted(recent_terminations, key=lambda record: record.timestamp, reverse=True)),
        error="; ".join(errors),
    )


def collect_user_activity(log_root: Path, *, activity_since: datetime) -> list[UserActivity]:
    """Collect recent activity from immediate user directories."""
    user_directories = sorted(
        (path for path in log_root.iterdir() if path.is_dir()),
        key=lambda path: path.name.casefold(),
    )
    return [read_user_activity(path, activity_since=activity_since) for path in user_directories]


def inspect_tlf(tlf_path: Path | None) -> TlfInspection:  # noqa: C901
    """Inspect one TLF with the parsing functions used by ``TLFProcessor``."""
    if tlf_path is None:
        return TlfInspection(status="NO TLF PATH")
    try:
        file_stat = tlf_path.stat()
    except FileNotFoundError:
        return TlfInspection(status="MISSING")
    except OSError:
        return TlfInspection(status="UNAVAILABLE")

    modified_at = datetime.fromtimestamp(file_stat.st_mtime)
    lines, last_lines = get_log_lines(
        logfile_path=tlf_path,
        is_large_file=file_stat.st_size > 10 * 1024 * 1024,
    )
    if not lines and not last_lines:
        return TlfInspection(status="EMPTY/UNREADABLE", modified_at=modified_at)

    data: dict[str, Any] = {}
    sim_complete = 0
    current_section: str | None = None
    for line in last_lines:
        data, sim_complete, current_section = search_for_completion(
            line=line,
            data_dict=data,
            sim_complete=sim_complete,
            current_section=current_section,
        )

    try:
        top_lines: Iterable[str]
        if lines:
            top_lines = lines[:5000]
            close_stream = None
        else:
            close_stream = tlf_path.open("r", encoding="utf-8", errors="replace")
            top_lines = islice(close_stream, 5000)
        try:
            success = 0
            spec_events = False
            spec_scen = False
            spec_var = False
            for line in top_lines:
                data, success, spec_events, spec_scen, spec_var = search_from_top(
                    line=line,
                    data_dict=data,
                    success=success,
                    spec_events=spec_events,
                    spec_scen=spec_scen,
                    spec_var=spec_var,
                )
                if "GPU_Device_IDs" in data:
                    break
        finally:
            if close_stream is not None:
                close_stream.close()
    except OSError:
        return TlfInspection(status="UNAVAILABLE", modified_at=modified_at)

    gpu_device_ids = str(data.get("GPU_Device_IDs", "-")).strip().rstrip(",").strip() or "-"
    final_runtime = data.get("Final_RunTime")
    runtime_seconds = round(float(final_runtime) * 3600) if isinstance(final_runtime, int | float) else None
    status = "COMPLETE" if is_complete_tlf(data_dict=data, sim_complete=sim_complete) else "INCOMPLETE"
    started_at = data.get("StartDate")
    return TlfInspection(
        status=status,
        gpu_device_ids=gpu_device_ids,
        gpu_names=recorded_gpu_names(tlf_path, started_at=started_at if isinstance(started_at, datetime) else None),
        runtime_seconds=runtime_seconds,
        modified_at=modified_at,
    )


def read_simulation_progress(record: ActivityRecord) -> SimulationProgress | None:
    """Read last known model time from the companion .tsf of a live run.

    The TUFLOW summary is updated as the model advances. It is independent
    of CodeMeter, which identifies the process but holds no model-time data.
    Incomplete, stale or non-running summaries are deliberately ignored.
    """
    if record.tlf_path is None:
        return None
    tsf_path = record.tlf_path.with_suffix(".tsf")
    try:
        file_stat = tsf_path.stat()
        if datetime.fromtimestamp(file_stat.st_mtime) < record.timestamp - timedelta(minutes=2):
            return None
        # TSF files are small key/value reports; cap reads to avoid large
        # accidental or malformed files while the solver is writing.
        with tsf_path.open("r", encoding="utf-8-sig", errors="replace") as stream:
            content = stream.read(128 * 1024)
    except (OSError, OverflowError, ValueError):
        return None

    fields: dict[str, str] = {}
    for line in content.splitlines():
        if "==" not in line:
            continue
        key, value = line.split("==", maxsplit=1)
        fields[key.strip().casefold()] = value.strip().strip('"')

    if fields.get("simulation status", "").casefold() not in {"started", "running"}:
        return None
    # A recycled TSF must not be attributed to an unrelated TLF. Compare
    # filenames rather than full paths (mapped drives and UNC may differ).
    reported_tlf = fields.get("tuflow log file")
    if not reported_tlf or PureWindowsPath(reported_tlf).name.casefold() != record.tlf_path.name.casefold():
        return None
    return _parse_tsf_progress_fields(fields)


def _parse_tsf_progress_fields(fields: dict[str, str]) -> SimulationProgress | None:
    """Validate numeric TSF progress fields without guessing missing values."""
    try:
        model_time = float(fields["simulation time (h)"])
        end_time = float(fields["simulation end time (h)"])
        start_value = fields.get("simulation start time (h)")
        start_time = float(start_value) if start_value is not None else None
        percent_value = fields.get("percentage complete (%)")
        percent = float(percent_value) if percent_value is not None else None
    except (KeyError, ValueError):
        return None
    if not math.isfinite(model_time) or not math.isfinite(end_time):
        return None
    # TSFs can be read while the solver updates them. Never display an
    # impossible model-time/end-time pair, even if Start Time is missing.
    if model_time > end_time and not math.isclose(model_time, end_time, rel_tol=0, abs_tol=1e-6):
        return None
    if start_time is not None and (
        not math.isfinite(start_time) or end_time <= start_time or model_time < start_time - 0.01
    ):
        return None
    if percent is not None and (not math.isfinite(percent) or not 0 <= percent <= 100):
        percent = None
    return SimulationProgress(
        model_time_hours=model_time,
        end_time_hours=end_time,
        percentage_complete=percent,
    )


def tlf_status_for_record(record: ActivityRecord, inspection: TlfInspection) -> str:
    """Reject a completed TLF that predates its corresponding start record."""
    if (
        inspection.status == "COMPLETE"
        and inspection.modified_at is not None
        and inspection.modified_at < record.timestamp - timedelta(minutes=2)
    ):
        return "STALE TLF"
    return inspection.status


def simulation_status(record: ActivityRecord, inspection: TlfInspection) -> str:
    """Classify one simulation without considering another model's completion."""
    tlf_status = tlf_status_for_record(record, inspection)
    if tlf_status == "COMPLETE":
        return "COMPLETED"
    if tlf_status == "INCOMPLETE":
        return "POSSIBLY RUNNING"
    return "UNKNOWN"


def find_project_folder(tlf_path: Path | None) -> Path | None:
    """Return the nearest ancestor whose name begins with ``TUFLOW``."""
    if tlf_path is None:
        return None
    for parent in tlf_path.parents:
        if parent.name.casefold().startswith("tuflow"):
            return parent
    return tlf_path.parent


def deduplicate_starts(entries: Iterable[tuple[str, ActivityRecord]]) -> list[tuple[str, ActivityRecord]]:
    """Keep the first occurrence of each launch, newest launches first."""
    newest: dict[tuple[str, ...], tuple[str, ActivityRecord]] = {}
    for user, record in entries:
        if record.tlf_path is not None:
            key = (
                "path",
                user.casefold(),
                str(record.tlf_path).casefold(),
                record.timestamp.isoformat(),
                record.machine.casefold(),
                record.licence_origin,
                record.seat,
            )
        else:
            key = (
                "fallback",
                user.casefold(),
                record.machine.casefold(),
                record.licence_origin,
                record.seat,
                record.model.casefold(),
                record.timestamp.isoformat(),
            )
        # Both keys include the timestamp, so another copy is necessarily tied.
        newest.setdefault(key, (user, record))
    return sorted(newest.values(), key=lambda item: item[1].timestamp, reverse=True)
