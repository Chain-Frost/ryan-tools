"""Detailed and compact TUFLOW CLI results, separate from authoritative CSV history."""

from __future__ import annotations

import json
import sys
from importlib.metadata import PackageNotFoundError, version
from itertools import islice
from typing import TYPE_CHECKING

from loguru import logger

from ..functions.tuflow.execution_history import identify_runs

if TYPE_CHECKING:
    from loguru import Message

    from ..orchestrators.tuflow.simulation_runner import RunnerSettings, RunOutcome
    from ..orchestrators.tuflow.simulation_workflow import WorkflowControls, WorkflowOutcome

_COMPACT_LIMIT = 5
_COMPACT_CHARS = 500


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
    """Distinguish observed exits from Resume skips in either output format."""

    def __init__(self, *, compact: bool = False) -> None:
        self._compact = compact
        self._console_count = 0
        self.error: str | None = None
        self._sink: int | None = None
        self._diagnostics: list[dict[str, str]] = []
        self._diagnostic_count = 0
        self._failures: list[RunOutcome] = []
        self._data: dict[str, object] = {}

    def compact_console(self, message: str) -> None:
        """Keep early diagnostics visible during long waits without streaming every issue."""
        self._console_count += 1
        if self._console_count <= _COMPACT_LIMIT:
            print(message.rstrip()[:_COMPACT_CHARS], file=sys.stderr)
        elif self._console_count == _COMPACT_LIMIT + 1:
            print("Further runner diagnostics suppressed. See the final totals.", file=sys.stderr)

    def attach(self) -> None:
        self._sink = logger.add(self._capture, level="WARNING", format="{message}")

    def detach(self) -> None:
        if self._sink is not None:
            logger.remove(self._sink)

    def _capture(self, message: Message) -> None:
        self._diagnostic_count += 1
        limit = _COMPACT_CHARS if self._compact else 1000
        if message.record["level"].name in {"ERROR", "CRITICAL"} and not self.error:
            self.error = message.record["message"][:limit]
        if len(self._diagnostics) < (_COMPACT_LIMIT if self._compact else 20):
            self._diagnostics.append(
                {"level": message.record["level"].name, "message": message.record["message"][:limit]}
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
            priority_order=settings.priority_order,
            check_inputs=controls.checking_inputs,
            working_directory=str(settings.working_directory),
            solver_exe=str(settings.working_directory / settings.executable),
            gpu_slots=settings.gpu_devices or ((),),
            history_path=str(settings.history_path),
            command_path=str(settings.export_path) if controls.exporting else None,
            preflight_report_path=str(controls.preflight_report_csv) if controls.preflight_report_csv else None,
        )
        if self._compact:
            self._data.update(
                tcf=str(settings.tcf) if settings.tcf else None,
                input_file_count=len(settings.input_files),
                variable_counts={
                    key: len(values.split()) if isinstance(values, str) else len(values)
                    for key, values in settings.run_variables.items()
                },
            )
        else:
            self._data.update(
                input_files=[str(settings.working_directory / path) for path in settings.input_files],
                run_variables=settings.run_variables,
            )

    def record(self, outcome: WorkflowOutcome, settings: RunnerSettings) -> None:
        plan = outcome.plan
        if plan is None:
            return
        batch = outcome.batch
        outcomes = batch.outcomes if batch else ()
        failed = sum(not item.successful for item in outcomes)
        self._data.update(
            planned=len(plan.runs),
            duplicates_dropped=plan.duplicates_dropped,
            skipped=outcome.skipped,
            succeeded=len(outcomes) - failed,
            failed=failed,
            unobserved=len(batch.selected) - len(outcomes) if batch else 0,
            interrupted=bool(batch and batch.interrupted),
            preflight_passed=outcome.preflight_passed,
            advisory_status=outcome.advisory_status,
        )
        if self._compact:
            # Avoid materializing the full manifest or hashing every run for a preview.
            self._failures = list(islice((item for item in outcomes if not item.successful), _COMPACT_LIMIT))
            self._data.update(
                failure_examples=[
                    {"run_index": item.run.index, "tcf": str(item.run.tcf), "flags": item.run.flags, **_observed(item)}
                    for item in self._failures
                ],
                failures_omitted=failed - len(self._failures),
            )
            return

        runs = plan.manifest()
        identities = identify_runs(
            plan, fallback_executable=settings.executable, base_directory=settings.working_directory
        )
        pending: set[int] = {run.index for run in batch.selected} if batch else set()
        observed = {item.run.index: item for item in outcomes}
        for run, row in zip(plan.runs, runs, strict=True):
            row["run_key"] = identities[run.index].key
            if batch is None:
                row["status"] = "planned"
            elif run.index in observed:
                row.update(_observed(observed[run.index]))
            else:
                row["status"] = "unobserved" if run.index in pending else "skipped"
        self._data["runs"] = runs

    def to_text(self, code: int) -> str:
        """Summarise a compact invocation even when no plan could be built."""
        fields = (
            "operation",
            "planned",
            "duplicates_dropped",
            "succeeded",
            "failed",
            "skipped",
            "unobserved",
            "interrupted",
            "preflight_passed",
            "advisory_status",
        )
        parts = [f"{key}={self._data[key]}" for key in fields if self._data.get(key) is not None]
        parts.extend((f"diagnostics={self._diagnostic_count}", f"exit_code={code}"))
        lines = ["TUFLOW " + " ".join(parts)]
        for item in self._failures:
            reason = item.error or f"exit={item.return_code}"
            lines.append(f"run={item.run.index} {reason[:_COMPACT_CHARS]} tcf={item.run.tcf.name}")
        for key in ("history_path", "command_path", "preflight_report_path"):
            if self._data.get(key) and (key != "history_path" or self._data["operation"] == "run"):
                lines.append(f"{key}={self._data[key]}")
        if code and self.error:
            lines.append(f"error={self.error[:_COMPACT_CHARS]}")
        return "\n".join(lines)

    def to_json(self, code: int) -> str:
        data = self._data.copy()
        if self._compact:
            data.update(compact=True, diagnostics_omitted=self._diagnostic_count - len(self._diagnostics))
        return json.dumps(
            {
                "schema_version": 1,
                "exit_code": code,
                "error": self.error if code else None,
                "diagnostic_count": self._diagnostic_count,
                "diagnostics": self._diagnostics,
                **data,
            },
            separators=(",", ":"),
        )
