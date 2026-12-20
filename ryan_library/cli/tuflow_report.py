"""Machine-readable TUFLOW CLI results, separate from authoritative CSV history."""

from __future__ import annotations

import json
from importlib.metadata import PackageNotFoundError, version
from typing import TYPE_CHECKING

from loguru import logger

from ..functions.tuflow.execution_history import identify_runs

if TYPE_CHECKING:
    from loguru import Message

    from ..orchestrators.tuflow.simulation_runner import RunnerSettings, RunOutcome
    from ..orchestrators.tuflow.simulation_workflow import WorkflowControls, WorkflowOutcome


def _observed(item: RunOutcome) -> dict[str, object]:
    status = "succeeded" if item.successful else "failed"
    return {
        "status": "launch_error" if item.pid is None and item.error else status,
        "pid": item.pid,
        "gpu_flags": item.gpu_flags,
        "return_code": item.return_code,
        "error": item.error,
        "started_at": item.started_at.astimezone().isoformat() if item.started_at else None,
        "finished_at": item.finished_at.astimezone().isoformat(),
    }


class RunnerReport:
    """Describe the full ordered selection and distinguish exits from Resume skips."""

    def __init__(self) -> None:
        self.error: str | None = None
        self._sink: int | None = None
        self._diagnostics: list[dict[str, str]] = []
        self._diagnostic_count = 0
        self._data: dict[str, object] = {}

    def attach(self) -> None:
        self._sink = logger.add(self._capture, level="WARNING", format="{message}")

    def detach(self) -> None:
        if self._sink is not None:
            logger.remove(self._sink)

    def _capture(self, message: Message) -> None:
        self._diagnostic_count += 1
        if message.record["level"].name in {"ERROR", "CRITICAL"} and not self.error:
            self.error = message.record["message"][:1000]
        if len(self._diagnostics) < 20:
            self._diagnostics.append(
                {"level": message.record["level"].name, "message": message.record["message"][:1000]}
            )

    def configure(self, settings: RunnerSettings, controls: WorkflowControls, *, wrapper_version: str) -> None:
        try:
            library_version = version("ryan-tools")
        except PackageNotFoundError:
            library_version = None
        self._data.update(
            wrapper_version=wrapper_version,
            library_version=library_version,
            operation=controls.operation.value,
            continuation=controls.continuation.value,
            mode=settings.mode,
            input_files=[str(settings.working_directory / path) for path in settings.input_files],
            run_variables=settings.run_variables,
            priority_order=settings.priority_order,
            check_inputs=controls.checking_inputs,
            working_directory=str(settings.working_directory),
            solver_exe=str(settings.working_directory / settings.executable),
            gpu_slots=settings.gpu_devices or ((),),
            history_path=str(settings.history_path),
            command_path=str(settings.export_path) if controls.exporting else None,
            preflight_report_path=str(controls.preflight_report_csv) if controls.preflight_report_csv else None,
        )

    def record(self, outcome: WorkflowOutcome, settings: RunnerSettings) -> None:
        plan = outcome.plan
        if plan is None:
            return
        runs = plan.manifest()
        identities = identify_runs(
            plan, fallback_executable=settings.executable, base_directory=settings.working_directory
        )
        batch = outcome.batch
        pending: set[int] = {run.index for run in batch.selected} if batch else set()
        observed = {item.run.index: item for item in batch.outcomes} if batch else {}
        for run, row in zip(plan.runs, runs, strict=True):
            row["run_key"] = identities[run.index].key
            if batch is None:
                row["status"] = "planned"
            elif run.index in observed:
                row.update(_observed(observed[run.index]))
            else:
                row["status"] = "unobserved" if run.index in pending else "skipped"
        self._data.update(
            planned=len(runs),
            duplicates_dropped=plan.duplicates_dropped,
            skipped=outcome.skipped,
            succeeded=sum(item.successful for item in observed.values()),
            failed=sum(not item.successful for item in observed.values()),
            unobserved=len(pending - observed.keys()),
            interrupted=bool(batch and batch.interrupted),
            preflight_passed=outcome.preflight_passed,
            advisory_status=outcome.advisory_status,
            runs=runs,
        )

    def to_json(self, code: int) -> str:
        return json.dumps(
            {
                "schema_version": 1,
                "exit_code": code,
                "error": self.error if code else None,
                "diagnostic_count": self._diagnostic_count,
                "diagnostics": self._diagnostics,
                **self._data,
            },
            separators=(",", ":"),
        )
