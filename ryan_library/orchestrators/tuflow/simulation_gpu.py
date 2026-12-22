"""Inspect external GPU occupancy and present scheduler availability."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal, TypeAlias

from loguru import logger

if TYPE_CHECKING:
    from ...functions.live_dashboard import WorkflowAlert

from ...functions.tuflow.gpu_devices import gpu_group_label

GpuAvailabilityIssueKind: TypeAlias = Literal["occupied", "unknown_assignment", "inspection_incomplete", "query_failed"]


@dataclass(frozen=True, slots=True)
class GpuAvailabilityIssue:
    """One confirmed or uncertain reason configured GPU slots cannot run."""

    kind: GpuAvailabilityIssueKind
    slot_indexes: frozenset[int]
    gpu_ids: frozenset[int] = frozenset()
    pids: tuple[int, ...] = ()
    detail: str = ""


@dataclass(frozen=True, slots=True)
class GpuAvailability:
    """One local process-inspection result used by guarded scheduling."""

    blocked_slots: frozenset[int] = frozenset()
    issues: tuple[GpuAvailabilityIssue, ...] = ()


def blocked_external_gpu_slots(
    groups: tuple[tuple[str, ...], ...],
    *,
    exclude_pids: set[int],
    eligible_slots: frozenset[int] | None = None,
) -> GpuAvailability:
    """Inspect only GPU groups the runner has not yet claimed for this batch.

    CodeMeter reports licence allocations, but not a reliable GPU ID mapping.
    Explicit -puN assignments are comparable only in a verified shared CUDA
    selection environment; differing or unreadable environments remain unknown.
    Our own children are excluded; claimed slots are reserved by the runner.
    """
    from ...functions.tuflow.gpu_occupancy import gpu_ids_from_flags, local_gpu_occupancy

    all_slots = frozenset(range(len(groups))) if eligible_slots is None else eligible_slots
    if not all_slots:
        return GpuAvailability()
    try:
        snapshot = local_gpu_occupancy(exclude_pids=exclude_pids)
    except Exception as exc:  # noqa: BLE001 - optional inspection must not stop computation
        return GpuAvailability(
            issues=(
                GpuAvailabilityIssue(
                    kind="query_failed",
                    slot_indexes=all_slots,
                    detail=f"Local TUFLOW process query failed: {exc}",
                ),
            ),
        )
    issues: list[GpuAvailabilityIssue] = []
    if snapshot.inspection_incomplete or snapshot.unknown_pids:
        if snapshot.unknown_pids:
            issues.append(
                GpuAvailabilityIssue(
                    kind="unknown_assignment",
                    slot_indexes=all_slots,
                    pids=snapshot.unknown_pids,
                    detail="TUFLOW is running but its physical GPU assignment could not be determined.",
                )
            )
        if snapshot.inspection_incomplete:
            issues.append(
                GpuAvailabilityIssue(
                    kind="inspection_incomplete",
                    slot_indexes=all_slots,
                    detail=snapshot.detail
                    or "Local process inspection was incomplete; configured GPUs cannot be declared free.",
                )
            )

    blocked: set[int] = set()
    group_ids = tuple(gpu_ids_from_flags(group) for group in groups)
    for process in snapshot.assigned:
        process_slots: set[int] = set()
        overlapping_ids: set[int] = set()
        for index in all_slots:
            overlap = group_ids[index].intersection(process.gpu_ids)
            if overlap:
                blocked.add(index)
                process_slots.add(index)
                overlapping_ids.update(overlap)
        if process_slots:
            issues.append(
                GpuAvailabilityIssue(
                    kind="occupied",
                    slot_indexes=frozenset(process_slots),
                    gpu_ids=frozenset(overlapping_ids),
                    pids=(process.pid,),
                    detail="Confirmed from explicit switches and matching CUDA selection environments.",
                )
            )
    return GpuAvailability(blocked_slots=frozenset(blocked), issues=tuple(issues))


def _gpu_availability_lines(
    availability: GpuAvailability,
    groups: tuple[tuple[str, ...], ...],
    *,
    interval_seconds: float,
    device_names: Mapping[int, str] | None = None,
) -> tuple[str, ...]:
    """Build shared terminal/dashboard detail for one unavailable state."""
    lines: list[str] = []
    for issue in availability.issues:
        if issue.kind == "occupied":
            gpu_text = ", ".join(f"-pu{identifier}" for identifier in sorted(issue.gpu_ids))
            pid_text = ", ".join(str(pid) for pid in issue.pids)
            lines.append(f"TUFLOW {gpu_text}: OCCUPIED - external TUFLOW PID {pid_text}")
        elif issue.kind == "unknown_assignment":
            pid_text = ", ".join(str(pid) for pid in issue.pids)
            lines.append(f"GPU assignment UNKNOWN for external TUFLOW PID {pid_text}")
        else:
            lines.extend(f"GPU status UNKNOWN - {issue.detail}".splitlines())

    blocked_labels = [gpu_group_label(groups[index], device_names) for index in sorted(availability.blocked_slots)]
    available_labels = [
        gpu_group_label(group, device_names)
        for index, group in enumerate(groups)
        if index not in availability.blocked_slots
    ]
    if blocked_labels:
        lines.append(f"Excluded from scheduling: {', '.join(blocked_labels)}")
    if any(issue.kind != "occupied" for issue in availability.issues):
        lines.append("GPU inspection uncertain - continuing without verified availability; GPU sharing is possible")
    if available_labels:
        lines.append(f"Eligible GPU slot(s) may continue: {', '.join(available_labels)}")
    else:
        lines.append("ALL CONFIGURED GPU SLOTS BLOCKED - queued batch is waiting")
    lines.append(f"Next availability check in {interval_seconds:g} seconds")
    return tuple(lines)


def log_gpu_availability_transition(
    availability: GpuAvailability,
    previous: GpuAvailability,
    groups: tuple[tuple[str, ...], ...],
    *,
    interval_seconds: float,
    device_names: Mapping[int, str] | None = None,
) -> None:
    """Emit prominent errors only when the external restriction changes."""
    if availability == previous:
        if availability.blocked_slots:
            logger.info(
                "GPU availability restriction is unchanged; {} of {} configured slot(s) remain blocked. "
                "Next check in {}s.",
                len(availability.blocked_slots),
                len(groups),
                interval_seconds,
            )
        return
    if previous.blocked_slots and not availability.issues:
        logger.success("Confirmed GPU restrictions cleared; queued scheduling may resume.")
    if not availability.issues:
        if previous.issues:
            logger.success("GPU inspection recovered; no external GPU restrictions detected.")
        return
    details = "\n".join(
        _gpu_availability_lines(availability, groups, interval_seconds=interval_seconds, device_names=device_names)
    )
    if availability.blocked_slots:
        logger.error("GPU AVAILABILITY ERROR\n{}", details)
    else:
        logger.warning("GPU INSPECTION WARNING - CONTINUING\n{}", details)


def gpu_dashboard_alert(
    availability: GpuAvailability,
    groups: tuple[tuple[str, ...], ...],
    *,
    interval_seconds: float,
    device_names: Mapping[int, str] | None = None,
) -> WorkflowAlert | None:
    """Translate scheduling state into the dashboard's reusable alert model."""
    if not availability.issues:
        return None
    from ...functions.live_dashboard import WorkflowAlert

    blocked = bool(availability.blocked_slots)
    return WorkflowAlert(
        title="GPU AVAILABILITY ERROR" if blocked else "GPU INSPECTION WARNING - CONTINUING",
        border_style="bright_red" if blocked else "yellow",
        title_style="bold bright_red" if blocked else "bold yellow",
        body_style="bold red" if blocked else "yellow",
        lines=_gpu_availability_lines(
            availability, groups, interval_seconds=interval_seconds, device_names=device_names
        ),
    )


def gpu_startup_message(groups: tuple[tuple[str, ...], ...]) -> None:
    """Exactly one external snapshot for an executing (nonempty) batch."""
    from ...functions.tuflow.gpu_occupancy import gpu_conflicts, gpu_ids_from_flags, local_gpu_occupancy

    try:
        snapshot = local_gpu_occupancy()
    except Exception as exc:  # noqa: BLE001 - external inspection cannot gate launches
        logger.warning("Startup GPU inspection unavailable: {}; assignments are unknown.", exc)
        return
    if not snapshot.assigned and not snapshot.unknown_pids and not snapshot.inspection_incomplete:
        logger.success("{}", snapshot.detail or "No other running local TUFLOW models detected.")
    assigned = {identifier for process in snapshot.assigned for identifier in process.gpu_ids}
    capacity = [tuple(sorted(gpu_ids_from_flags(group))) for group in groups]
    configured_ids: set[int] = {identifier for group in capacity for identifier in group}
    if groups and capacity and all(group and set(group).intersection(assigned) for group in capacity):
        details = ", ".join(
            f"PID {pid}: TUFLOW switches {', '.join(f'-pu{identifier}' for identifier in sorted(identifiers))}"
            for pid, identifiers in gpu_conflicts(configured_ids, snapshot.assigned)
        )
        logger.warning("All configured GPU groups appear occupied by external TUFLOW runs ({}).", details)
    elif snapshot.assigned and groups:
        logger.info("Configured GPU pool has capacity against confirmed external assignments.")
    elif snapshot.assigned and not groups:
        logger.warning("GPU assignment is automatic; external model GPU sharing cannot be assessed.")
    if snapshot.unknown_pids:
        logger.warning("External TUFLOW GPU assignments are unknown for PIDs {}.", snapshot.unknown_pids)
    if snapshot.inspection_incomplete:
        logger.warning("{}", snapshot.detail or "Local process inspection is incomplete; GPU capacity is uncertain.")
    if groups and any(not group for group in capacity):
        logger.warning("At least one configured GPU group has no explicit device identifier.")
