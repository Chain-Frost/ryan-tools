# ryan_library/functions/live_dashboard.py
"""Stateful Rich renderer for long-running workflow dashboards.

This module owns display concerns only: task state, summary counts, table
columns, Rich Live lifecycle, and rendering. It does not start worker pools,
decide how work items are processed. Optional file properties are sampled by a
separate background helper and consumed during coordinator refreshes. Use
``dashboard_workflow.run_dashboard_workflow`` when a wrapper needs generic
serial/multiprocessing execution wired into this dashboard.
"""

from __future__ import annotations

import datetime
import math
import time
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from itertools import islice
from pathlib import Path
from threading import RLock
from types import TracebackType
from typing import Literal

import colorama
from rich import box
from rich.console import Console, Group, RenderableType
from rich.live import Live
from rich.markup import escape
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from .file_metadata import FileSizeProbe, TaskFiles, format_file_size

WorkflowStatus = Literal["QUEUED", "RUNNING", "OK", "SKIP", "FAIL"]
WorkflowColumnSource = Literal["index", "status", "duration", "label", "detail", "metadata"]
WorkflowOverflow = Literal["fold", "crop", "ellipsis", "ignore"]
WorkflowPhase = str
WorkflowOutcome = Literal["SUCCESS", "SKIPPED", "FAILED", "INTERRUPTED"]

_LIVE_PANEL_FIXED_ROW_ALLOWANCE = 12
_FIRST_GROUP_EXTRA_ROW_ALLOWANCE = 2
_ADDITIONAL_GROUP_ROW_ALLOWANCE = 6


class _DashboardConsole(Console):
    """Keep cursor measurement, rendering and output in one transaction.

    Rich buffers per thread and locks writes, but a background stdout message
    can otherwise render Live's shared frame before another thread writes it.
    The coordinator takes this same context before calling Live, maintaining
    console-before-Live lock order for both refreshes and redirected messages.
    """

    def __init__(self) -> None:
        super().__init__()
        self._render_lock = RLock()

    def __enter__(self) -> _DashboardConsole:
        self._render_lock.acquire()
        super().__enter__()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        try:
            super().__exit__(exc_type, exc_value, traceback)
        finally:
            self._render_lock.release()


def _empty_metadata() -> dict[str, str]:
    return {}


@dataclass(slots=True, frozen=True)
class WorkflowColumn:
    """Describe one rendered table column.

    ``source`` chooses which part of a ``WorkflowTask`` is shown. For
    ``source="metadata"``, ``metadata_key`` selects the value from the task's
    metadata dictionary. This lets wrappers add domain-specific columns such as
    file size, scenario, or model name without changing the renderer.

    Combining ``no_wrap=True`` with ``overflow="ellipsis"`` lets a column
    shrink before other no-wrap columns while keeping its header and cells
    on one line. Ordinary wrapping columns retain their configured overflow.
    """

    header: str
    source: WorkflowColumnSource
    metadata_key: str = ""
    justify: Literal["left", "center", "right"] = "left"
    no_wrap: bool = False
    overflow: WorkflowOverflow = "fold"
    min_width: int | None = None


@dataclass(slots=True)
class WorkflowTask:
    """Mutable state for one visible unit of work.

    Wrappers normally create these through ``LiveWorkflowDashboard.set_tasks``.
    The dashboard updates timestamps when tasks are marked running or finished,
    then derives durations and summary counts during rendering.
    """

    index: int
    label: str
    metadata: dict[str, str] = field(default_factory=_empty_metadata)
    status: WorkflowStatus = "QUEUED"
    detail: str = ""
    started_time: datetime.datetime | None = None
    finished_time: datetime.datetime | None = None


@dataclass(slots=True, frozen=True)
class WorkflowMetric:
    """One optional, caller-owned aggregate measure; None means unknown.

    A total can be discovered later. Units are displayed verbatim: callers
    must distinguish decimal MB, binary MiB and file-size metadata from
    instrumented bytes read. The renderer never measures work itself.
    """

    label: str
    value: int | float | str | None = None
    unit: str = ""
    total: int | float | None = None
    metadata: str = ""

    def __post_init__(self) -> None:
        if not self.label.strip():
            msg = "WorkflowMetric.label must be non-empty."
            raise ValueError(msg)
        for name, value in (("value", self.value), ("total", self.total)):
            if isinstance(value, bool) or (isinstance(value, (int, float)) and not math.isfinite(value)):
                msg = f"WorkflowMetric.{name} must be a finite number, string or None."
                raise ValueError(msg)
        if self.total is not None and self.total < 0:
            msg = "WorkflowMetric.total must be non-negative."
            raise ValueError(msg)

    def display(self) -> str:
        value = "?" if self.value is None else str(self.value)
        total = "" if self.total is None else f"/{self.total}"
        unit = f" {self.unit}" if self.unit else ""
        metadata = f" ({self.metadata})" if self.metadata else ""
        return f"{self.label} {value}{total}{unit}{metadata}"


def validate_dashboard_settings(*, refresh_per_second: float, max_rows: int) -> None:
    """Reject invalid effective display settings before starting processing."""
    if (
        isinstance(refresh_per_second, bool)
        or not isinstance(refresh_per_second, (int, float))  # pyright: ignore[reportUnnecessaryIsInstance]
        or not math.isfinite(refresh_per_second)
        or refresh_per_second <= 0
    ):
        msg = "live_refresh_per_second must be a finite number greater than 0 (e.g. 2.0)."
        raise ValueError(msg)
    if isinstance(max_rows, bool) or not isinstance(max_rows, int) or max_rows < 1:  # pyright: ignore[reportUnnecessaryIsInstance]
        msg = "live_max_rows must be a positive integer (e.g. 25)."
        raise ValueError(msg)


@dataclass(slots=True, frozen=True)
class WorkflowAlert:
    """Persistent workflow alert rendered above the normal dashboard panel."""

    title: str
    lines: tuple[str, ...]
    border_style: str = "bright_red"
    title_style: str = "bold bright_red"
    body_style: str = "bold red"


DEFAULT_WORKFLOW_COLUMNS: tuple[WorkflowColumn, ...] = (
    WorkflowColumn(header="#", source="index", justify="right", no_wrap=True),
    WorkflowColumn(header="State", source="status", no_wrap=True),
    WorkflowColumn(header="Duration", source="duration", no_wrap=True),
    WorkflowColumn(header="Item", source="label", overflow="fold"),
    WorkflowColumn(header="Detail", source="detail", overflow="fold"),
)


class LiveWorkflowDashboard:
    """Reusable Rich dashboard for file/process oriented workflows.

    The public methods are intentionally state-oriented: set the task list,
    update task states, set summary metrics, and refresh. That keeps this class
    usable with any execution model, including simple loops, thread pools, or
    the multiprocessing runner in ``dashboard_workflow.py``.

    ``group_by`` optionally names a metadata key identifying groups of rows.
    Each visible group gets a separate table panel under the shared summary.
    ``group_label_key`` supplies its human-readable title; the identity key is
    used when no label is supplied. Row limits apply across all groups.
    ``group_shared_metadata`` optionally maps each group identity to metadata
    values known to be constant across the caller's complete selection. These
    values are displayed once below the group title instead of in row columns.
    The caller must establish constancy before creating the dashboard.
    ``newest_first`` displays selected started tasks in descending registration
    order without changing active-task selection or the initial queued preview.
    """

    def __init__(
        self,
        *,
        title: str,
        subtitle: str = "",
        enabled: bool = True,
        refresh_per_second: float = 2.0,
        max_rows: int = 10,
        columns: Sequence[WorkflowColumn] | None = None,
        transient: bool = True,
        screen: bool = False,
        clear_before_exit: bool = False,
        group_by: str | None = None,
        group_label_key: str | None = None,
        newest_first: bool = False,
        group_shared_metadata: Mapping[str, Mapping[str, str]] | None = None,
    ) -> None:
        validate_dashboard_settings(refresh_per_second=refresh_per_second, max_rows=max_rows)
        if enabled:
            # Rich inspects console capabilities when Console is constructed.
            # Enable native ANSI handling first so Windows terminals can update
            # the live region in place instead of leaving old frames behind.
            colorama.just_fix_windows_console()
        self.title: str = title
        self.subtitle: str = subtitle
        self.enabled: bool = enabled
        self.refresh_per_second: float = refresh_per_second
        self.max_rows: int = max_rows
        self.columns: tuple[WorkflowColumn, ...] = tuple(columns or DEFAULT_WORKFLOW_COLUMNS)
        self._configured_columns = self.columns
        self._task_files: tuple[tuple[Path, ...], ...] = ()
        self._file_sizes: FileSizeProbe | None = None
        self.transient: bool = transient
        self.screen: bool = screen
        self.clear_before_exit: bool = clear_before_exit
        self.group_by: str | None = group_by
        self.group_label_key: str | None = group_label_key
        self.newest_first: bool = newest_first
        self._group_shared_metadata = {
            identity: dict(values) for identity, values in (group_shared_metadata or {}).items()
        }
        self.console: Console = _DashboardConsole()
        self._live: Live | None = None
        self._last_refresh: float = 0.0
        self._tasks: dict[int, WorkflowTask] = {}
        self._completed_order: deque[int] = deque(maxlen=max_rows)
        self._active_count: int = 0
        self._extra_metrics: dict[str, str] = {}
        self._metrics: tuple[WorkflowMetric, ...] = ()
        self._phase: WorkflowPhase = ""
        self._context_depth: int = 0
        self._final_summary_sent: bool = False

        self._alert: WorkflowAlert | None = None
        self._failure_record_path: Path | None = None

    def __enter__(self) -> LiveWorkflowDashboard:
        self._context_depth += 1
        if self._context_depth == 1 and self.enabled and self.console.is_terminal:
            try:
                self._start_file_sizes()
                self._live = Live(
                    self._render(),
                    console=self.console,
                    screen=self.screen,
                    # Coordinators refresh this snapshot. A background writer
                    # can race log-driven redraws and leave partial frames.
                    auto_refresh=False,
                    refresh_per_second=self.refresh_per_second,
                    transient=self.transient,
                    redirect_stdout=True,
                    redirect_stderr=True,
                    vertical_overflow="crop",
                )
                with self.console:
                    self._live.__enter__()
            except BaseException:
                self._live = None
                self._context_depth -= 1
                if self._context_depth == 0:
                    self._stop_file_sizes()
                raise
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        if self._context_depth == 0:
            return
        self._context_depth -= 1
        if self._context_depth == 0:
            self._refresh_file_sizes()
            self._stop_file_sizes()
        if self._context_depth == 0 and self._live is not None:
            try:
                with self.console:
                    if self.clear_before_exit and self.transient:
                        # Rich redraws its final renderable during stop(), even
                        # for transient displays. Replace the panel with a blank
                        # frame first so a terminal reflow cannot leave its
                        # header visible beneath the final summary.
                        self._live.update("", refresh=True)
                    self._live.__exit__(exc_type, exc_val, exc_tb)
            finally:
                self._live = None

    def set_tasks(
        self,
        labels: Sequence[str],
        metadata: Sequence[Mapping[str, object]] | None = None,
        *,
        files: Sequence[TaskFiles] | None = None,
    ) -> None:
        """Replace all dashboard tasks using one-based display indexes.

        ``metadata`` is optional per-task context used by configurable columns.
        Missing metadata values render as blank cells.
        ``files`` identifies each task's input file or file group. Sizes are
        sampled in the background only for an enabled interactive display.
        """
        self._stop_file_sizes()
        self._task_files = ()
        self.columns = self._configured_columns
        self._tasks = {}
        for index, label in enumerate(labels, start=1):
            raw_metadata: Mapping[str, object] = metadata[index - 1] if metadata and index <= len(metadata) else {}
            self._tasks[index] = WorkflowTask(
                index=index,
                label=label,
                metadata={key: str(value) for key, value in raw_metadata.items() if value is not None},
            )
        self._completed_order.clear()
        self._failure_record_path = None
        self._active_count = 0
        self._final_summary_sent = False
        if files is not None:
            self.set_task_files(files)
        self.refresh()

    def set_task_files(self, files: Sequence[TaskFiles]) -> None:
        """Attach input paths without performing filesystem calls on the coordinator."""
        if len(files) != len(self._tasks):
            msg = "Supply one file or file group per dashboard task"
            raise ValueError(msg)
        groups = tuple((item,) if isinstance(item, Path) else tuple(item) if item is not None else () for item in files)
        if groups == self._task_files:
            return
        self._stop_file_sizes()
        self._task_files = groups
        if not any(groups):
            self.columns = self._configured_columns
            return
        if not any(column.source == "metadata" and column.metadata_key == "size" for column in self.columns):
            self.columns = (
                *self.columns[:2],
                WorkflowColumn(header="Size", source="metadata", metadata_key="size", justify="right", no_wrap=True),
                *self.columns[2:],
            )
        if self._context_depth > 0:
            self._start_file_sizes()

    def _start_file_sizes(self) -> None:
        if self._file_sizes is None and any(self._task_files) and self.enabled and self.console.is_terminal:
            self._file_sizes = FileSizeProbe(self._task_files, max_pending=max(10, self.max_rows * 2))
            self._file_sizes.start()

    def _refresh_file_sizes(self) -> None:
        if self._file_sizes is not None:
            for index, size in self._file_sizes.poll():
                values: dict[str, object] = {"size": "unknown" if size is None else format_file_size(size)}
                if size is not None:
                    values["size_bytes"] = size
                self.update_task(index=index, metadata=values, refresh=False)

    def _stop_file_sizes(self) -> None:
        if self._file_sizes is not None:
            self._file_sizes.cancel()
            self._file_sizes = None

    def set_active_count(self, count: int, *, refresh: bool = True) -> None:
        """Set active worker count for workflows that cannot name running tasks."""
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:  # pyright: ignore[reportUnnecessaryIsInstance]
            msg = "active worker count must be a non-negative integer."
            raise ValueError(msg)
        self._active_count = count
        if refresh:
            self.refresh()

    def set_extra_metrics(self, metrics: Mapping[str, object]) -> None:
        """Set short summary metrics displayed above the task table."""
        self._extra_metrics = {key: str(value) for key, value in metrics.items()}
        self.refresh()

    def set_metrics(self, metrics: Sequence[WorkflowMetric]) -> None:
        """Replace optional workflow-defined aggregate measures.

        Do not include measures which have no meaning for this workflow.
        Use value=None (rather than zero) for a genuinely unknown value.
        """
        self._metrics = tuple(metrics)
        self.refresh()

    def set_phase(self, phase: str) -> None:
        """Show phase transitions immediately, even between ordinary throttled updates."""
        if not phase.strip():
            msg = "Workflow phase must be non-empty."
            raise ValueError(msg)
        self._phase = phase
        self.refresh(force=True)

    def finish(self, *, outcome: WorkflowOutcome, detail: str = "") -> None:
        """Print one final outcome; plain/redirected mode never draws Live frames."""
        if self._final_summary_sent:
            return
        self._final_summary_sent = True
        if self.enabled:
            counts = {
                status: sum(task.status == status for task in self._tasks.values()) for status in ("OK", "SKIP", "FAIL")
            }
            suffix = f" - {detail}" if detail else ""
            self.print(
                f"{self.title}: {outcome} (OK {counts['OK']}, SKIP {counts['SKIP']}, FAIL {counts['FAIL']}){suffix}"
            )

    def set_alert(self, alert: WorkflowAlert | None, *, refresh: bool = True) -> None:
        """Show, replace, or clear one persistent alert above the dashboard."""
        self._alert = alert
        if refresh:
            self.refresh(force=True)

    def set_failure_record_path(self, path: Path, *, refresh: bool = True) -> None:
        """Opt in to persistent failed rows and show the caller's durable record.

        The workflow must write the complete record before setting this path.
        Task labels and reasons remain in the existing task state; no second
        failure history is accumulated. Replacing tasks clears the record.
        """
        self._failure_record_path = path.absolute()
        if refresh:
            self.refresh(force=True)

    def _failure_note(self, *, omitted: int) -> Text | None:
        if self._failure_record_path is None:
            return None
        return Text(
            f"Failed files not shown: {omitted}. Full failure record:\n{self._failure_record_path}",
            style="red",
            overflow="fold",
        )

    def mark_running(
        self,
        *,
        index: int,
        detail: str = "",
        metadata: Mapping[str, object] | None = None,
        refresh: bool = True,
    ) -> None:
        """Mark one task as running and start/restart its duration timer."""
        task: WorkflowTask | None = self._tasks.get(index)
        if task is None:
            return
        task.status = "RUNNING"
        task.detail = detail
        if metadata:
            task.metadata.update({key: str(value) for key, value in metadata.items() if value is not None})
        task.started_time = datetime.datetime.now()
        task.finished_time = None
        if refresh:
            self.refresh()

    def mark_finished(
        self,
        *,
        index: int,
        status: WorkflowStatus,
        detail: str = "",
        metadata: Mapping[str, object] | None = None,
        refresh: bool = True,
    ) -> None:
        """Mark one task as finished and keep it in the recent-history table."""
        task: WorkflowTask | None = self._tasks.get(index)
        if task is None:
            return
        task.status = status
        task.detail = detail
        if metadata:
            task.metadata.update({key: str(value) for key, value in metadata.items() if value is not None})
        task.finished_time = datetime.datetime.now()
        if task.started_time is None:
            task.started_time = task.finished_time
        if index in self._completed_order:
            self._completed_order.remove(index)
        self._completed_order.append(index)
        if refresh:
            self.refresh()

    def update_task(
        self,
        *,
        index: int,
        metadata: Mapping[str, object] | None = None,
        detail: str | None = None,
        refresh: bool = True,
    ) -> None:
        """Update observations without changing a task's status or duration.

        Metadata is merged with the existing values. ``detail=None`` retains
        the current detail, while an empty string deliberately clears it.
        Updates use the normal refresh throttle rather than restarting a task.
        """
        task = self._tasks.get(index)
        if task is None:
            return
        if metadata is not None:
            for key, value in metadata.items():
                task.metadata[key] = str(value)
        if detail is not None:
            task.detail = detail
        if refresh:
            self.refresh()

    def print(self, message: str) -> None:
        """Print through the dashboard console so output coexists with Live."""
        self.console.print(message, markup=False)

    def refresh(self, *, force: bool = False) -> None:
        """Refresh the dashboard, throttling non-forced updates."""
        self._refresh_file_sizes()
        if not self.enabled or self._live is None:
            return
        now_monotonic: float = time.monotonic()
        min_interval: float = 1.0 / self.refresh_per_second
        if force or now_monotonic - self._last_refresh >= min_interval:
            with self.console:
                self._live.update(self._render(), refresh=True)
            self._last_refresh = now_monotonic

    def _compact_failure_render(self, *, failed_count: int) -> RenderableType | None:
        """Keep the record and progress accessible if a full table would be cropped."""
        note = self._failure_note(omitted=failed_count)
        if note is None:
            return None
        width = max(1, self.console.size.width)
        height = self.console.size.height
        note_rows = len(note.wrap(self.console, width))
        if height - note_rows > _LIVE_PANEL_FIXED_ROW_ALLOWANCE:
            return None

        capacity = min(max(1, self.max_rows // 2), max(height - note_rows - 1, 0))
        failures = list(islice((task for task in self._tasks.values() if task.status == "FAIL"), capacity))
        compact_note = self._failure_note(omitted=failed_count - len(failures))
        if compact_note is None:
            return None
        finished = sum(task.status in {"OK", "SKIP", "FAIL"} for task in self._tasks.values())
        progress = Text(
            f"Finished {finished}/{len(self._tasks)} | FAIL {failed_count} | {self._phase}",
            no_wrap=True,
            overflow="ellipsis",
        )
        details = [
            Text(f"{task.index:03d} {task.label}: {task.detail}", style="red", no_wrap=True, overflow="ellipsis")
            for task in failures
        ]
        return Group(compact_note, progress, *details)

    def _render(self) -> RenderableType:
        failed_count = 0
        if self._failure_record_path is not None:
            failed_count = sum(task.status == "FAIL" for task in self._tasks.values())
            if self._alert is None:
                compact = self._compact_failure_render(failed_count=failed_count)
                if compact is not None:
                    return compact

        summary: Table = self._build_summary()
        task_tables: RenderableType = (
            self._build_task_table() if self.group_by is None else self._build_grouped_task_tables()
        )
        dashboard_panel = Panel(
            Group(summary, task_tables),
            title=self.title,
            subtitle=self.subtitle,
            border_style="cyan",
        )
        renderable: RenderableType = dashboard_panel
        if self._failure_record_path is not None:
            visible_failures = sum(task.status == "FAIL" for task in self._visible_tasks())
            note = self._failure_note(omitted=failed_count - visible_failures)
            if note is not None:
                renderable = Group(note, dashboard_panel)
        if self._alert is None:
            return renderable
        alert_panel = Panel(
            Text("\n".join(self._alert.lines), style=self._alert.body_style),
            title=Text(self._alert.title, style=self._alert.title_style),
            border_style=self._alert.border_style,
            expand=True,
        )
        return Group(alert_panel, renderable)

    def _build_summary(self) -> Table:
        effective_max_rows: int = self._effective_max_rows()
        total: int = len(self._tasks)
        counts: dict[WorkflowStatus, int] = {
            "QUEUED": 0,
            "RUNNING": 0,
            "OK": 0,
            "SKIP": 0,
            "FAIL": 0,
        }
        for task in self._tasks.values():
            counts[task.status] += 1

        finished: int = counts["OK"] + counts["SKIP"] + counts["FAIL"]
        active: int = self._active_count or counts["RUNNING"]

        summary = Table.grid(expand=True)
        summary.add_column(justify="left")
        summary.add_column(justify="left")
        summary.add_column(justify="left")
        summary.add_column(justify="left")
        row_limit = self._format_row_limit(effective_max_rows=effective_max_rows)
        summary.add_row(
            f"finished {finished}/{total}",
            f"active {active}",
            f"queued {counts['QUEUED']}",
            f"{self._phase} | {row_limit}" if self._phase else row_limit,
        )
        summary.add_row(
            f"OK {counts['OK']}",
            f"SKIP {counts['SKIP']}",
            f"FAIL {counts['FAIL']}",
            self._format_extra_metrics(),
        )
        return summary

    def _format_extra_metrics(self) -> str:
        values = [f"{key} {value}" for key, value in self._extra_metrics.items()]
        values.extend(metric.display() for metric in self._metrics)
        return " | ".join(values)

    def _build_task_table(
        self,
        rows: Sequence[WorkflowTask] | None = None,
        *,
        shared_metadata: Mapping[str, str] | None = None,
    ) -> Table:
        columns = tuple(
            column
            for column in self.columns
            if not (shared_metadata and column.source == "metadata" and column.metadata_key in shared_metadata)
        )
        # A shared summary replaces the otherwise blank top/bottom table edges,
        # so the extra line does not consume any of the existing task-row budget.
        table = Table(box=box.SIMPLE_HEAVY, expand=True, show_edge=not shared_metadata)
        for column in columns:
            shrinkable = column.no_wrap and column.overflow == "ellipsis"
            header = Text(column.header, no_wrap=True, overflow="ellipsis") if shrinkable else column.header
            table.add_column(
                header,
                justify=column.justify,
                # Rich protects no-wrap columns from preferential shrinking.
                # Keep ellipsized cells on one line through Text instead, so
                # long descriptions give up width before row identity/status.
                no_wrap=column.no_wrap and not shrinkable,
                overflow=column.overflow,
                min_width=column.min_width,
            )

        if rows is None:
            rows = self._visible_tasks()
        if not rows:
            values = _empty_row_values(columns=columns, message="Waiting for work")
            table.add_row(
                *(_table_cell(value=value, column=column) for column, value in zip(columns, values, strict=True)),
                style="dim",
            )
            return table

        for task in rows:
            table.add_row(
                *(_table_cell(value=self._column_value(task=task, column=column), column=column) for column in columns)
            )
        return table

    def _build_grouped_task_tables(self) -> RenderableType:
        rows = self._visible_tasks()
        if self.group_by is None or not rows:
            return self._build_task_table(rows)

        groups: dict[str, list[WorkflowTask]] = {}
        for task in rows:
            identity = task.metadata.get(self.group_by, "")
            groups.setdefault(identity, []).append(task)

        panels: list[Panel] = []
        for identity, grouped_rows in groups.items():
            title = identity
            if self.group_label_key is not None:
                title = grouped_rows[0].metadata.get(self.group_label_key, "") or identity
            shared = self._group_shared_metadata.get(identity)
            content: RenderableType = self._build_task_table(grouped_rows, shared_metadata=shared)
            if shared:
                summary = "Common: " + " | ".join(f"{key}={value}" for key, value in shared.items())
                content = Group(Text(summary, no_wrap=True, overflow="ellipsis"), content)
            panels.append(
                Panel(
                    content,
                    title=Text(title or "Unspecified", no_wrap=True, overflow="ellipsis"),
                    border_style="cyan",
                )
            )
        return Group(*panels)

    def _column_value(self, *, task: WorkflowTask, column: WorkflowColumn) -> str:
        if column.source == "index":
            return f"{task.index:03d}"
        if column.source == "status":
            style: str = self._status_style(status=task.status)
            return f"[{style}]{task.status}[/{style}]"
        if column.source == "duration":
            return self._task_duration(task=task)
        if column.source == "label":
            return escape(task.label)
        if column.source == "detail":
            return escape(task.detail)
        return escape(task.metadata.get(column.metadata_key, ""))

    def _visible_tasks(self) -> list[WorkflowTask]:
        """Return rows to render, prioritising active work over history.

        Running tasks take selection priority, recent finished tasks fill spare
        rows, and queued tasks appear only while nothing has started. The default
        display puts running tasks first; newest_first orders selected started
        tasks by descending index, independent of when they finish.
        """
        rows = self._select_tasks(self._effective_max_rows())
        if self.newest_first and any(task.status != "QUEUED" for task in rows):
            rows.sort(key=lambda task: task.index, reverse=True)
        return rows

    def _select_tasks(self, max_rows: int) -> list[WorkflowTask]:
        """Select rows globally before assigning them to any group panels."""
        running: list[WorkflowTask] = [
            task for task in sorted(self._tasks.values(), key=lambda item: item.index) if task.status == "RUNNING"
        ]
        if self._failure_record_path is not None:
            # Reserve a bounded share for the earliest failures. The existing
            # task state owns their identities/reasons, even after deque eviction.
            failures = list(
                islice(
                    (task for task in self._tasks.values() if task.status == "FAIL"),
                    max(1, max_rows // 2),
                )
            )
            if failures:
                running = running[: max_rows - len(failures)]
                remaining = max_rows - len(running) - len(failures)
                recent = [
                    self._tasks[index]
                    for index in self._completed_order
                    if index in self._tasks and self._tasks[index].status in {"OK", "SKIP"}
                ]
                return [*running, *failures, *(recent[-remaining:] if remaining else [])]

        if len(running) >= max_rows:
            return running[:max_rows]

        remaining_rows: int = max(max_rows - len(running), 0)
        recent_indexes: list[int] = list(self._completed_order)[-remaining_rows:] if remaining_rows else []
        recent: list[WorkflowTask] = [self._tasks[index] for index in recent_indexes if index in self._tasks]

        if running or recent:
            return [*running, *recent]

        queued: list[WorkflowTask] = [
            task for task in sorted(self._tasks.values(), key=lambda item: item.index) if task.status == "QUEUED"
        ]
        return queued[:max_rows]

    def _effective_max_rows(self) -> int:
        """Clamp visible task rows so the live region fits in the terminal."""
        terminal_height: int = self.console.size.height
        alert_rows = len(self._alert.lines) + 2 if self._alert is not None else 0
        # Budget for the actual wrapped record path, including narrow terminals.
        note_rows = 0
        if self._failure_record_path is not None:
            note = self._failure_note(omitted=sum(task.status == "FAIL" for task in self._tasks.values()))
            if note is not None:
                note_rows = len(note.wrap(self.console, max(1, self.console.size.width)))
        available_rows = terminal_height - _LIVE_PANEL_FIXED_ROW_ALLOWANCE - alert_rows - note_rows
        max_rows = min(self.max_rows, max(available_rows, 1))
        if self.group_by is None:
            return max_rows

        rows = self._select_tasks(max_rows)
        if not rows:
            return max_rows
        # Retain the same selection priority if the group panels require fewer
        # rows: all active work first, then newest history. Queued rows keep
        # their original order and appear only before any work has started.
        priority_rows: list[WorkflowTask] = []
        recent_rows: list[WorkflowTask] = []
        for task in rows:
            if task.status in {"RUNNING", "QUEUED"}:
                priority_rows.append(task)
            else:
                recent_rows.append(task)
        priority_rows.extend(reversed(recent_rows))

        identities: set[str] = set()
        group_allowance = 0
        for row_number, task in enumerate(priority_rows, start=1):
            identities.add(task.metadata.get(self.group_by, ""))
            # The first nested panel adds two border rows; each subsequent
            # panel also repeats the table header, rule and padding.
            group_allowance = _FIRST_GROUP_EXTRA_ROW_ALLOWANCE + (len(identities) - 1) * _ADDITIONAL_GROUP_ROW_ALLOWANCE
            if row_number + group_allowance > available_rows:
                return max(row_number - 1, 1)
        return min(max_rows, max(available_rows - group_allowance, 1))

    def _format_row_limit(self, *, effective_max_rows: int) -> str:
        if effective_max_rows == self.max_rows:
            return f"rows <= {self.max_rows}"
        return f"rows <= {effective_max_rows}/{self.max_rows}"

    def _task_duration(self, *, task: WorkflowTask) -> str:
        if task.started_time is None:
            return ""
        end_time: datetime.datetime = task.finished_time or datetime.datetime.now()
        return _format_duration((end_time - task.started_time).total_seconds())

    @staticmethod
    def _status_style(*, status: WorkflowStatus) -> str:
        if status == "OK":
            return "green"
        if status == "SKIP":
            return "yellow"
        if status == "FAIL":
            return "red"
        if status == "RUNNING":
            return "cyan"
        return "dim"


def _format_duration(total_seconds: float) -> str:
    seconds: int = max(int(total_seconds), 0)
    hours, rem = divmod(seconds, 3600)
    minutes, seconds = divmod(rem, 60)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}"


def _table_cell(*, value: str, column: WorkflowColumn) -> str | Text:
    """Preserve literal escaped values and styles while allowing ellipsis sizing."""
    if not (column.no_wrap and column.overflow == "ellipsis"):
        return value
    text = Text.from_markup(value, overflow="ellipsis")
    text.no_wrap = True
    return text


def _empty_row_values(*, columns: Sequence[WorkflowColumn], message: str) -> list[str]:
    if not columns:
        return []
    return [message if index == 0 else "" for index, _ in enumerate(columns)]
