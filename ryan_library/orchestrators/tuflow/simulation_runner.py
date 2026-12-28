"""Launch and supervise TUFLOW processes. Re-export the established planning and reporting API."""

from __future__ import annotations

import math
import os
import shlex
import subprocess
import sys
import time
from collections import deque
from collections.abc import Callable, Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import datetime
from threading import Event
from typing import TYPE_CHECKING, Protocol, TypeAlias, cast

from loguru import logger

if TYPE_CHECKING:
    from ...functions.live_dashboard import LiveWorkflowDashboard
    from ...functions.tuflow.run_progress import LogProgressSnapshot

from ...functions.tuflow.command_plan import (
    CommandPlan,
    CommandPlanError,
    PlannedRun,
    is_gpu_switch,
    normalize_plan_path,
)
from ...functions.tuflow.gpu_devices import gpu_device_label, local_cuda_device_names
from .run_progress import AdvisoryRunProgress, ProgressUpdate
from .simulation_checks import AdvisoryInputCheck, check_plan_only
from .simulation_export import export_batch_commands, render_batch_commands
from .simulation_gpu import (
    GpuAvailability,
    GpuAvailabilityIssue,
    GpuAvailabilityIssueKind,
    gpu_dashboard_alert,
    log_gpu_availability_transition,
)
from .simulation_gpu import blocked_external_gpu_slots as _blocked_external_gpu_slots
from .simulation_gpu import gpu_startup_message as _gpu_startup_message
from .simulation_plan import (
    RunMode,
    RunnerSettings,
    display_runner_path,
    launch_command,
    prepare_plan,
    validate_launch_executable,
)

__all__ = [
    "AdvisoryInputCheck",
    "BatchOutcome",
    "BeforeLaunch",
    "GpuAvailability",
    "GpuAvailabilityIssue",
    "GpuAvailabilityIssueKind",
    "ObservedCompletion",
    "RunMode",
    "RunOutcome",
    "RunnerSettings",
    "check_plan_only",
    "display_runner_path",
    "export_batch_commands",
    "launch_plan",
    "prepare_plan",
    "render_batch_commands",
    "validate_launch_executable",
]


@dataclass(frozen=True, slots=True)
class RunOutcome:
    """One definitive launch failure or an actually observed process exit."""

    run: PlannedRun
    return_code: int | None
    started_at: datetime | None
    finished_at: datetime
    pid: int | None
    error: str | None = None
    gpu_flags: tuple[str, ...] | None = None

    @property
    def successful(self) -> bool:
        return self.return_code == 0 and self.error is None


@dataclass(frozen=True, slots=True)
class BatchOutcome:
    """Observed outcomes in completion order, not delayed console order."""

    selected: tuple[PlannedRun, ...]
    outcomes: tuple[RunOutcome, ...]
    interrupted: bool = False

    @property
    def successful(self) -> bool:
        return (
            not self.interrupted
            and len(self.outcomes) == len(self.selected)
            and all(result.successful for result in self.outcomes)
        )

    @property
    def exit_code(self) -> int:
        return 0 if self.successful else 1


# Scope 04 supplies the persistence implementation, not another plan class.
BeforeLaunch: TypeAlias = Callable[[PlannedRun], None]
ObservedCompletion: TypeAlias = Callable[[RunOutcome], None]


class _ProcessHandle(Protocol):
    """Process operations the scheduler actually uses, including during cleanup.

    Both real subprocess.Popen objects and deterministic test doubles satisfy
    this interface; tests no longer pretend a fake is a Popen instance.
    """

    pid: int

    def poll(self) -> int | None: ...

    def terminate(self) -> None: ...

    def wait(self, timeout: float | None = None) -> int: ...

    def kill(self) -> None: ...


_ProcessFactory: TypeAlias = Callable[..., _ProcessHandle]


@dataclass(slots=True)
class _OwnedChild:
    run: PlannedRun
    process: _ProcessHandle
    started_at: datetime
    slot: int | None


def _launch_flag_layout(plan: CommandPlan) -> tuple[tuple[str, int, bool], ...]:
    """Stable columns with flags classified by variation across the selected plan."""
    run_values = [{key.lower(): value for key, value in run.flag_pairs} for run in plan.runs]
    keys = sorted(
        {key for values in run_values for key in values},
        key=lambda key: (key[0] != "e", int(key[1:])),
    )
    return tuple(
        (
            key,
            max(len(values[key]) for values in run_values if key in values),
            len({values.get(key) for values in run_values}) == 1,
        )
        for key in keys
    )


def _launch_flag_text(run: PlannedRun, layout: tuple[tuple[str, int, bool], ...]) -> tuple[str, str]:
    """Keep changing flags prominent and align the dimmed constant flags."""
    values = {key.lower(): value for key, value in run.flag_pairs}
    changing: list[str] = []
    constant: list[str] = []
    for key, width, is_constant in layout:
        value = values.get(key)
        # Reserve a column for omitted flags when imported runs differ.
        cell = f"-{key} {value:<{width}}" if value is not None else " " * (len(key) + 2 + width)
        (constant if is_constant else changing).append(cell)
    return "  ".join(changing).rstrip(), "  ".join(constant).rstrip()


def _apply_priority(pid: int, name: str) -> None:
    """Set Windows child priority without assuming POSIX scheduling parity."""
    if sys.platform != "win32":
        return
    import psutil

    constants = {
        "LOW": psutil.IDLE_PRIORITY_CLASS,
        "BELOWNORMAL": psutil.BELOW_NORMAL_PRIORITY_CLASS,
        "NORMAL": psutil.NORMAL_PRIORITY_CLASS,
        "ABOVENORMAL": psutil.ABOVE_NORMAL_PRIORITY_CLASS,
        "HIGH": psutil.HIGH_PRIORITY_CLASS,
        "REALTIME": psutil.REALTIME_PRIORITY_CLASS,
    }
    psutil.Process(pid).nice(constants[name.upper()])


def _startupinfo(minimize: bool) -> subprocess.STARTUPINFO | None:
    if not minimize or sys.platform != "win32":
        return None
    info = subprocess.STARTUPINFO()
    info.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    info.wShowWindow = 7
    return info


def _stop_children(active: list[_OwnedChild]) -> None:
    """Request termination and observe exits; never invent successful completion."""
    for child in active:
        try:
            if child.process.poll() is None:
                child.process.terminate()
        except OSError as exc:
            logger.warning("Could not terminate TUFLOW PID {}: {}", child.process.pid, exc)
    for child in active:
        try:
            if child.process.poll() is None:
                child.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            try:
                child.process.kill()
                child.process.wait(timeout=5)
            except (OSError, subprocess.TimeoutExpired) as exc:
                logger.warning("Could not confirm termination of PID {}: {}", child.process.pid, exc)
        except OSError as exc:
            logger.warning("Could not confirm termination of PID {}: {}", child.process.pid, exc)


def _dashboard_tcf_key(run: PlannedRun) -> str:
    return os.path.normcase(str(normalize_plan_path(run.tcf)))


def _dashboard_shared_flags(runs: Sequence[PlannedRun]) -> dict[str, dict[str, str]]:
    """Find exact event/scenario values shared by every proposed run of each TCF."""
    shared: dict[str, dict[str, str]] = {}
    counts: dict[str, int] = {}
    for run in runs:
        identity = _dashboard_tcf_key(run)
        flags = run.flags
        counts[identity] = counts.get(identity, 0) + 1
        if identity not in shared:
            shared[identity] = flags
        else:
            shared[identity] = {key: value for key, value in shared[identity].items() if flags.get(key) == value}
    return {
        identity: dict(sorted(flags.items())) for identity, flags in shared.items() if counts[identity] > 1 and flags
    }


def _dashboard_metadata(
    plan: CommandPlan, settings: RunnerSettings, *, proposed_runs: Sequence[PlannedRun]
) -> list[dict[str, object]]:
    """Group launch rows using TCF labels from the complete selection."""
    name_paths: dict[str, set[str]] = {}
    for run in proposed_runs:
        key = _dashboard_tcf_key(run)
        name_paths.setdefault(run.tcf.name.casefold(), set()).add(key)
    rows: list[dict[str, object]] = []
    for run in plan.runs:
        label = run.tcf.name
        if len(name_paths[label.casefold()]) > 1:
            label = display_runner_path(run.tcf, settings.working_directory)
        rows.append(
            {
                "run_index": run.index,
                "tcf_key": _dashboard_tcf_key(run),
                "tcf_label": label,
                "gpu": "Pending",
                "end_hours": "--",
                "model_hours": "--",
                "progress": "--",
                **run.flags,
            }
        )
    return rows


def _progress_metadata(snapshot: LogProgressSnapshot) -> dict[str, str]:
    """Display hours and elapsed model fraction, never infer solver success."""
    values = {"end_hours": "--", "model_hours": "--", "progress": "--"}
    for key, value in (("end_hours", snapshot.end_hours), ("model_hours", snapshot.model_hours)):
        if value is not None and math.isfinite(value):
            values[key] = f"{value:.3f}"
    start, end, model = snapshot.start_hours, snapshot.end_hours, snapshot.model_hours
    if (
        start is not None
        and end is not None
        and model is not None
        and all(math.isfinite(value) for value in (start, end, model))
        and end > start
    ):
        fraction = min(100.0, max(0.0, 100.0 * (model - start) / (end - start)))
        values["progress"] = f"{fraction:.1f}"
    return values


def _progress_observation_detail(update: ProgressUpdate, *, stale_after: float) -> str | None:
    snapshot = update.snapshot
    state_labels = {"waiting": "waiting log", "unverified": "log unverified", "unavailable": "progress unavailable"}
    if snapshot.state in state_labels:
        return state_labels[snapshot.state]
    if snapshot.last_log_update is not None and math.isfinite(snapshot.last_log_update):
        age = max(0.0, time.time() - snapshot.last_log_update)
        if age >= stale_after:
            return f"log {int(age // 60)}m old"
    return "log warning" if update.warning else None


def _progress_diagnostic_detail(snapshot: LogProgressSnapshot) -> str | None:
    diagnostics: list[str] = []
    timestep: float | None = snapshot.timestep_seconds
    if timestep is not None and type(timestep) in (int, float) and math.isfinite(timestep) and timestep > 0:
        diagnostics.append(f"dt {timestep:.4g}s")
    mass_error: float | None = snapshot.final_mass_error_percent
    if mass_error is not None and type(mass_error) in (int, float) and math.isfinite(mass_error):
        diagnostics.append(f"ME {mass_error:.4g}%")
    return " / ".join(diagnostics) if diagnostics else None


def _progress_detail(
    update: ProgressUpdate,
    *,
    stale_after: float,
    show_diagnostics: bool = True,
    outcome_detail: str | None = None,
) -> str:
    """Describe observed work without turning a log phase into process status."""
    snapshot: LogProgressSnapshot = update.snapshot
    phase_labels: dict[str, str] = {
        "initialising": "Initialising",
        "solving": "Solving",
        "writing_results": "Writing results",
    }
    parts: list[str] = []
    if outcome_detail is not None:
        parts.append(outcome_detail)
    elif snapshot.phase is not None and snapshot.phase in phase_labels:
        parts.append(phase_labels[snapshot.phase])
    observation: str | None = _progress_observation_detail(update, stale_after=stale_after)
    if observation:
        parts.append(observation)
    diagnostics: str | None = _progress_diagnostic_detail(snapshot) if show_diagnostics else None
    if diagnostics:
        parts.append(diagnostics)
    if outcome_detail is None:
        parts.append(f"PID {update.pid}")
    return "; ".join(parts)


def _completion_timing(result: RunOutcome, progress: ProgressUpdate | None) -> str:
    """Show observed process duration and model time, retaining unknown values."""
    runtime = "--"
    if result.started_at is not None and result.pid is not None:
        seconds: int = max(0, int((result.finished_at - result.started_at).total_seconds()))
        hours, remainder = divmod(seconds, 3600)
        minutes, seconds = divmod(remainder, 60)
        runtime: str = f"{hours:02d}:{minutes:02d}:{seconds:02d}"
    model_hours: float | None = progress.snapshot.model_hours if progress is not None else None
    model: str = (
        f"{model_hours:.3f} h"
        if model_hours is not None and type(model_hours) in (int, float) and math.isfinite(model_hours)
        else "--"
    )
    return f"Runtime {runtime} | Model {model}"


def launch_plan(  # noqa: C901 - single owned-process lifecycle and observation boundary
    plan: CommandPlan,
    settings: RunnerSettings,
    *,
    on_before_launch: BeforeLaunch | None = None,
    on_observed_completion: ObservedCompletion | None = None,
    interrupted: Event | None = None,
    popen: _ProcessFactory | None = None,
    advisory: AdvisoryInputCheck | None = None,
    proposed_plan: CommandPlan | None = None,
) -> BatchOutcome:
    """Launch each immutable occurrence once, with its own cwd and argv.

    The prelaunch hook is called before Popen; the completion hook is called
    immediately when poll observes exit, *before* ordered console output.
    The hooks provide scope 04's append-only START/FINISH integration point.
    proposed_plan supplies the complete pre-Resume selection for dashboard columns
    and per-TCF shared flags; only plan is launched. Omit it when plan already
    contains all proposed runs.
    """
    if not plan.runs:
        message = "No selected simulations to launch"
        raise CommandPlanError(message)
    groups = settings.gpu_devices
    # Each configured GPU group is one execution slot; automatic placement
    # without explicit groups provides a single slot.
    capacity: int = len(groups) if groups else 1
    if capacity < 1:
        message = "No runner slots configured"
        raise CommandPlanError(message)
    stop: Event = interrupted if interrupted is not None else Event()
    # This cast applies to the genuine stdlib constructor, never to a fake.
    factory: _ProcessFactory = popen if popen is not None else cast(_ProcessFactory, subprocess.Popen)
    # Python stdout redirection alone cannot isolate inherited OS handles.
    streams: dict[str, object] = {}
    if settings.compact_output:
        streams["stdout"] = subprocess.DEVNULL
    elif settings.redirect_solver_stdout:
        streams["stdout"] = sys.stderr
    queue: deque[PlannedRun] = deque(plan.runs)
    active: list[_OwnedChild] = []
    owned_slots: set[int] = set()
    # Unlike owned_slots (live children), these batch reservations persist
    # after a child finishes. Reusing a claimed GPU needs no external rescan.
    claimed_slots: set[int] = set()
    outcomes: list[RunOutcome] = []
    ordered: dict[int, tuple[RunOutcome, ProgressUpdate | None]] = {}
    next_print = 0
    gpu_availability = GpuAvailability()
    next_gpu_check = 0.0
    # One global cooldown applies to starts across GPU slots and to observed
    # process completions (successful or failed). It never changes slot ownership.
    next_launch_at: float | None = None
    gpu_status: str | None = "Checking" if settings.wait_for_available_gpu and groups else None
    has_configured_gpu: bool = any(is_gpu_switch(token) for run in plan.runs for token in run.arguments)
    has_source_priority: bool = any(run.start_options for run in plan.runs)
    if has_configured_gpu:
        logger.warning("Python BATCH_COMMANDS -pu switches are exported but runner GPU groups control launches.")
    if has_source_priority:
        logger.info("Imported START priority/minimise/wait hints are replaced by runner scheduling settings.")
    if stop.is_set():
        return BatchOutcome(tuple(plan.runs), (), True)
    try:
        device_names = local_cuda_device_names()
    except Exception as exc:  # noqa: BLE001 - optional display metadata must not prevent launches
        logger.warning("GPU name inspection failed; continuing with device IDs: {}", exc)
        device_names = {}
    if device_names:
        logger.success(
            "Local CUDA device mapping for this launch environment: {}",
            "; ".join(gpu_device_label(identifier, device_names) for identifier in sorted(device_names)),
        )
    else:
        logger.warning("CUDA device names unavailable; continuing with -puN identifiers.")
    logger.info(
        "-puN uses TUFLOW/CUDA order, not NVIDIA or Windows display indexes. "
        "These names describe this launch environment; external processes may use different CUDA ordering. "
        "For older TUFLOW builds, verify device names in the model's .hpc.tlf."
    )
    logger.info(
        "TUFLOW launch cooldown: {}s between starts and after observed completion/failure (0 disables).",
        settings.wait_time_after_run,
    )
    if gpu_status is not None:
        logger.info(
            "Waiting for external GPU availability is enabled for {} configured group(s); recheck interval {}s.",
            len(groups),
            settings.gpu_check_interval_seconds,
        )
    else:
        if settings.wait_for_available_gpu and not groups:
            logger.warning(
                "WAIT_FOR_AVAILABLE_GPU cannot protect automatic GPU placement. "
                "Configure explicit -puN GPU_DEVICES to enable guarded scheduling."
            )
        _gpu_startup_message(groups)

    dashboard: LiveWorkflowDashboard | None = None
    progress_monitor: AdvisoryRunProgress | None = None
    latest_progress: dict[int, ProgressUpdate] = {}
    # Resume keeps the original logical indices. The renderer owns separate,
    # contiguous display slots and shows original indices through metadata.
    display_indices = {run.index: index for index, run in enumerate(plan.runs, 1)}
    launch_flag_layout = None if settings.compact_output else _launch_flag_layout(plan)

    def close_progress() -> None:
        nonlocal progress_monitor
        monitor = progress_monitor
        progress_monitor = None
        latest_progress.clear()
        if monitor is not None:
            try:
                monitor.close()
            except Exception as exc:  # noqa: BLE001 - optional cleanup must not affect owned solver processes
                logger.warning("Run progress monitoring cleanup failed; continuing simulations: {}", exc)

    def disable_progress(error: Exception, *, after_exit: bool = False) -> None:
        if after_exit:
            logger.warning(
                "Run progress monitoring unavailable after process exit; recorded outcome unchanged: {}", error
            )
        else:
            logger.warning("Run progress monitoring unavailable; continuing simulations: {}", error)
        close_progress()
        if dashboard is not None:
            try:
                for child in active:
                    dashboard.update_task(
                        index=display_indices[child.run.index],
                        metadata={"end_hours": "--", "model_hours": "--", "progress": "--"},
                        detail=f"PID {child.process.pid}; progress unavailable",
                        refresh=False,
                    )
            except Exception as exc:  # noqa: BLE001 - a failed optional display must not terminate owned children
                logger.warning("Could not clear unavailable progress from the dashboard: {}", exc)

    def finish_progress(result: RunOutcome) -> ProgressUpdate | None:
        progress_update = latest_progress.get(result.run.index)
        if progress_update is not None and (result.pid is None or progress_update.pid != result.pid):
            progress_update = None
        if progress_monitor is not None:
            try:
                if result.pid is None:
                    progress_monitor.discard(result.run.index)
                else:
                    pending = progress_monitor.finish(result.run.index, pid=result.pid)
                    if pending is not None and pending.run_index == result.run.index and pending.pid == result.pid:
                        progress_update = pending
                        if pending.warning:
                            logger.warning("Run {} log observation: {}", pending.run_index, pending.warning)
            except Exception as exc:  # noqa: BLE001 - observation cannot change an observed exit or continuation
                disable_progress(exc, after_exit=result.pid is not None)
        latest_progress.pop(result.run.index, None)
        return progress_update

    def postpone_next_launch() -> None:
        nonlocal next_launch_at
        if settings.wait_time_after_run <= 0:
            return
        deadline = time.monotonic() + settings.wait_time_after_run
        next_launch_at = max(next_launch_at, deadline) if next_launch_at is not None else deadline

    def observed(result: RunOutcome) -> None:
        nonlocal next_print
        # A finished solver, including a nonzero exit or failed Popen, starts
        # a new cooldown before the scheduler can replace it on any GPU slot.
        postpone_next_launch()
        outcomes.append(result)
        if on_observed_completion is not None:
            on_observed_completion(result)
        if settings.compact_output:
            # The summary uses observed results directly. No console ordering buffer is needed.
            return
        progress_update = finish_progress(result)
        ordered[result.run.index] = (result, progress_update)
        # Presentation can be ordered, but the lifecycle callback above cannot.
        while next_print < len(plan.runs) and plan.runs[next_print].index in ordered:
            item, item_progress = ordered.pop(plan.runs[next_print].index)
            logger.log(
                "SUCCESS" if item.successful else "ERROR",
                "Run {}: {} (exit {}){} | {}",
                item.run.index,
                "OK" if item.successful else "FAIL",
                item.return_code,
                f": {item.error}" if item.error else "",
                _completion_timing(item, item_progress),
            )
            next_print += 1
        if dashboard is not None:
            outcome_detail = result.error or f"Exit {result.return_code}"
            completion_detail = outcome_detail
            completion_metadata: dict[str, str] | None = {"gpu": "Not launched"} if result.pid is None else None
            if progress_update is not None:
                try:
                    metadata = _progress_metadata(progress_update.snapshot)
                    detail = _progress_detail(
                        progress_update,
                        stale_after=max(60.0, settings.progress_poll_interval_seconds * 3),
                        show_diagnostics=settings.show_progress_diagnostics,
                        outcome_detail=outcome_detail,
                    )
                    completion_metadata = metadata
                    completion_detail = detail
                except Exception as exc:  # noqa: BLE001 - optional terminal observations cannot change the exit
                    disable_progress(exc, after_exit=True)
            dashboard.mark_finished(
                index=display_indices[result.run.index],
                status="OK" if result.successful else "FAIL",
                detail=completion_detail,
                metadata=completion_metadata,
                refresh=False,
            )
            dashboard.set_active_count(len(active), refresh=False)
            dashboard.refresh(force=True)

    def poll_children() -> bool:
        any_finished = False
        for child in active.copy():
            code = child.process.poll()
            if code is None:
                continue
            active.remove(child)
            if child.slot is not None:
                owned_slots.discard(child.slot)
            group = groups[child.slot] if child.slot is not None else ()
            observed(RunOutcome(child.run, code, child.started_at, datetime.now(), child.process.pid, gpu_flags=group))
            any_finished = True
        return any_finished

    if settings.use_live_dashboard and not settings.compact_output:
        from ...functions.live_dashboard import LiveWorkflowDashboard, WorkflowColumn

        # Include any actual launch selection not supplied by the caller's
        # proposed plan, without counting the same immutable run twice.
        proposed_runs = (proposed_plan or plan).runs
        proposed_set = set(proposed_runs)
        dashboard_runs = proposed_runs + tuple(run for run in plan.runs if run not in proposed_set)
        flag_keys = sorted({key for run in dashboard_runs for key, _ in run.flag_pairs})
        dashboard = LiveWorkflowDashboard(
            title="TUFLOW simulations",
            subtitle="Batch: "
            + (" ".join(flag for flag in shlex.split(settings.batch_commands) if not is_gpu_switch(flag)) or "(none)"),
            refresh_per_second=settings.live_refresh_per_second,
            max_rows=settings.live_max_rows,
            transient=False,
            group_by="tcf_key",
            group_label_key="tcf_label",
            newest_first=True,
            group_shared_metadata=_dashboard_shared_flags(dashboard_runs),
            columns=(
                WorkflowColumn("Run", "metadata", metadata_key="run_index", justify="right", no_wrap=True, min_width=3),
                *(
                    WorkflowColumn(key, "metadata", metadata_key=key, no_wrap=True, overflow="ellipsis")
                    for key in flag_keys
                ),
                WorkflowColumn("Status", "status", no_wrap=True, min_width=7),
                WorkflowColumn("GPU", "metadata", metadata_key="gpu", no_wrap=True, min_width=4),
                WorkflowColumn("End (h)", "metadata", metadata_key="end_hours", justify="right", no_wrap=True),
                WorkflowColumn("Model (h)", "metadata", metadata_key="model_hours", justify="right", no_wrap=True),
                WorkflowColumn("%", "metadata", metadata_key="progress", justify="right", no_wrap=True),
                WorkflowColumn("Elapsed", "duration", no_wrap=True, min_width=8),
                WorkflowColumn("Detail", "detail", no_wrap=True, overflow="ellipsis"),
            ),
        )
        dashboard.set_tasks(
            labels=[" ".join(f"{key} {value}" for key, value in run.flag_pairs) or "(no flags)" for run in plan.runs],
            metadata=_dashboard_metadata(plan, settings, proposed_runs=dashboard_runs),
        )
    with dashboard if dashboard is not None else nullcontext():
        try:
            if dashboard is not None and settings.monitor_progress:
                try:
                    progress_monitor = AdvisoryRunProgress(interval_seconds=settings.progress_poll_interval_seconds)
                    progress_monitor.start()
                except Exception as exc:  # noqa: BLE001 - optional monitoring must never prevent solver execution
                    disable_progress(exc)
            while queue or active:
                if advisory is not None:
                    advisory.drain()
                if dashboard is not None:
                    if progress_monitor is not None:
                        try:
                            for update in progress_monitor.drain():
                                latest_progress[update.run_index] = update
                                if update.warning:
                                    logger.warning(
                                        "Run {} progress unavailable: {}; solver continues.",
                                        update.run_index,
                                        update.warning,
                                    )
                            for child in active:
                                update = latest_progress.get(child.run.index)
                                if update is not None and update.pid == child.process.pid:
                                    dashboard.update_task(
                                        index=display_indices[child.run.index],
                                        metadata=_progress_metadata(update.snapshot),
                                        detail=_progress_detail(
                                            update,
                                            stale_after=max(60.0, settings.progress_poll_interval_seconds * 3),
                                            show_diagnostics=settings.show_progress_diagnostics,
                                        ),
                                        refresh=False,
                                    )
                        except Exception as exc:  # noqa: BLE001 - corrupt/failed observations cannot cancel computation
                            disable_progress(exc)
                    metrics: dict[str, object] = {}
                    if advisory is not None:
                        metrics["Input checks"] = advisory.status
                    if gpu_status is not None:
                        metrics["GPU slots"] = gpu_status
                    if metrics:
                        dashboard.set_extra_metrics(metrics)
                    dashboard.refresh()
                if stop.is_set():
                    break
                if poll_children() and gpu_status is not None:
                    next_gpu_check = 0.0
                paused_for_launch_cooldown = False
                while queue and len(active) < capacity and not stop.is_set():
                    # Poll during the cooldown: a child can exit between two
                    # starts, extending the deadline from its observed finish.
                    if poll_children() and gpu_status is not None:
                        next_gpu_check = 0.0
                    if next_launch_at is not None:
                        launch_wait = max(0.0, next_launch_at - time.monotonic())
                        if launch_wait:
                            # Small interruptible slices keep the dashboard,
                            # input checks and other child completions responsive.
                            stop.wait(min(launch_wait, 0.1))
                            paused_for_launch_cooldown = True
                            break
                    if (
                        gpu_status is not None
                        and len(claimed_slots) < len(groups)
                        and time.monotonic() >= next_gpu_check
                    ):
                        inspected_availability = _blocked_external_gpu_slots(
                            groups,
                            exclude_pids={child.process.pid for child in active},
                            eligible_slots=frozenset(range(len(groups))) - claimed_slots,
                        )
                        log_gpu_availability_transition(
                            inspected_availability,
                            gpu_availability,
                            groups,
                            interval_seconds=settings.gpu_check_interval_seconds,
                            device_names=device_names,
                        )
                        gpu_availability = inspected_availability
                        if dashboard is not None:
                            dashboard.set_alert(
                                gpu_dashboard_alert(
                                    gpu_availability,
                                    groups,
                                    interval_seconds=settings.gpu_check_interval_seconds,
                                    device_names=device_names,
                                ),
                                refresh=False,
                            )
                        gpu_status = f"{len(groups) - len(gpu_availability.blocked_slots)}/{len(groups)} eligible"
                        if any(issue.kind != "occupied" for issue in gpu_availability.issues):
                            gpu_status += " (inspection uncertain)"
                        next_gpu_check = time.monotonic() + settings.gpu_check_interval_seconds
                    slot = (
                        next(
                            (
                                i
                                for i in range(len(groups))
                                if i not in owned_slots and i not in gpu_availability.blocked_slots
                            ),
                            None,
                        )
                        if groups
                        else None
                    )
                    if groups and slot is None:
                        break
                    if stop.is_set():
                        break
                    run = queue.popleft()
                    group = groups[slot] if slot is not None else ()
                    args = launch_command(run, settings, group)
                    started = datetime.now()
                    if on_before_launch is not None:
                        on_before_launch(run)
                    progress_started_at = time.time()
                    try:
                        process = factory(
                            args=args,
                            cwd=str(settings.working_directory),
                            creationflags=subprocess.CREATE_NEW_CONSOLE if sys.platform == "win32" else 0,
                            startupinfo=_startupinfo(settings.minimize_on_launch),
                            **streams,
                        )
                    except OSError as exc:
                        observed(
                            RunOutcome(
                                run, None, started, datetime.now(), None, f"Launch failed: {exc}", gpu_flags=group
                            )
                        )
                        continue
                    # A successful process start also spaces initial launches
                    # when several GPU groups are free concurrently.
                    postpone_next_launch()
                    # Ownership must precede priority, presentation or another fallible operation.
                    active.append(_OwnedChild(run, process, started, slot))
                    if slot is not None:
                        owned_slots.add(slot)
                        claimed_slots.add(slot)
                    if gpu_status is not None and len(claimed_slots) == len(groups):
                        # All configured GPUs are reserved for this batch; do not
                        # leave an old inspection warning on the live dashboard.
                        gpu_availability = GpuAvailability()
                        gpu_status = f"{len(groups)}/{len(groups)} claimed"
                        if dashboard is not None:
                            dashboard.set_alert(None, refresh=False)
                    if progress_monitor is not None:
                        try:
                            progress_monitor.register(run, pid=process.pid, started_at=progress_started_at)
                        except Exception as exc:  # noqa: BLE001 - retain child ownership after optional observer failure
                            disable_progress(exc)
                    try:
                        _apply_priority(process.pid, settings.computational_priority)
                    except Exception as exc:  # noqa: BLE001 - keep ownership after Popen succeeds
                        logger.warning("PID {} launched but process priority could not be set: {}", process.pid, exc)
                    if launch_flag_layout is not None:
                        changing_flags, constant_flags = _launch_flag_text(run, launch_flag_layout)
                        logger.opt(colors=True).info(
                            "Run {} / {} | {}{}<dim>{}</dim> | PID {} [{}] | {}",
                            f"{run.index:0{len(str(len(plan.runs)))}d}",
                            len(plan.runs),
                            changing_flags,
                            " | " if changing_flags and constant_flags else "",
                            constant_flags,
                            process.pid,
                            " ".join(group) or "Auto",
                            display_runner_path(args[-1], settings.working_directory),
                        )
                    if dashboard is not None:
                        dashboard.mark_running(
                            index=display_indices[run.index],
                            detail=f"PID {process.pid}",
                            metadata={"gpu": " ".join(group) or "Auto"},
                            refresh=False,
                        )
                        dashboard.set_active_count(len(active), refresh=False)
                        dashboard.refresh(force=True)
                    if poll_children() and gpu_status is not None:
                        next_gpu_check = 0.0
                if active:
                    time.sleep(0.1)
                elif queue and gpu_status is not None and not paused_for_launch_cooldown:
                    # No owned children and no pending launch cooldown: wait for
                    # another GPU scan. After a cooldown slice, return to the
                    # outer loop instead; the GPU may already be available.
                    # Avoid accidentally waiting until the next GPU poll.
                    remaining = max(0.0, next_gpu_check - time.monotonic())
                    dashboard_interval = 1.0 / settings.live_refresh_per_second if dashboard is not None else remaining
                    stop.wait(min(dashboard_interval, remaining))
            if stop.is_set():
                logger.warning("Batch interrupted. Terminating owned child processes.")
                _stop_children(active)
                poll_children()
            if advisory is not None:
                advisory.drain()
                if dashboard is not None:
                    dashboard.set_extra_metrics(
                        {"Input checks": advisory.status if advisory.finished.is_set() else "Incomplete"}
                    )
        finally:
            close_progress()
            if active:
                _stop_children(active)
                poll_children()
    return BatchOutcome(tuple(plan.runs), tuple(outcomes), stop.is_set())
