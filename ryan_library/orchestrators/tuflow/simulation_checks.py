"""Report TUFLOW preflight results synchronously or in an advisory thread."""

from __future__ import annotations

import itertools
from collections.abc import Sequence
from pathlib import Path, PurePath
from queue import Empty, SimpleQueue
from threading import Event, Lock, Thread
from typing import TYPE_CHECKING

from loguru import logger

if TYPE_CHECKING:
    from .command_preflight import CommandPreflightIssueGroup, CommandPreflightReport

from ...functions.tuflow.command_plan import (
    CommandPlan,
)
from .command_preflight import group_preflight_issues
from .simulation_plan import display_runner_path


def _input_issue_run_label(indices: Sequence[int]) -> str:
    """Compact consecutive affected run indices into ranges."""
    ranges: list[str] = []
    for _, group in itertools.groupby(enumerate(indices), key=lambda pair: pair[1] - pair[0]):
        consecutive = [index for _, index in group]
        first, last = consecutive[0], consecutive[-1]
        ranges.append(str(first) if first == last else f"{first}-{last}")
    return ", ".join(ranges)


def _input_issue_group_message(group: CommandPreflightIssueGroup, *, advisory: bool = False) -> str:
    """Show the diagnostics once and identify every affected run."""
    issue = group.issues[0]
    run, finding = issue.run, issue.finding
    base = Path(run.working_directory).absolute()

    def display(value: str | PurePath) -> str:
        return display_runner_path(value, base)

    indices = sorted({entry.run.index for entry in group.issues})
    source = display(run.source)
    selection = ""
    if len(indices) == 1:
        run_label = f"run {run.index}"
        selection = "".join(f" -{key} {value}" for key, value in run.flag_pairs)
        source = f"{source}:{run.line_start}"
        if run.line_end != run.line_start:
            source = f"{source}-{run.line_end}"
    else:
        run_label = f"runs {_input_issue_run_label(indices)}"
    owner = (
        display(finding.owner_control_file) if finding.owner_control_file is not None else "Not provided by validator"
    )
    if finding.line_number is not None:
        owner = f"{owner}:{finding.line_number}"
    detail = finding.detail
    if finding.csv_columns:
        columns = ", ".join(repr(column) for column in finding.csv_columns)
        detail = f"{detail.rstrip('. ')}. Required CSV columns: {columns}."
    message = (
        f"{'Input advisory' if advisory else 'Input check'} {run_label}: "
        f"{'WARNING' if advisory else finding.status.upper()} — {display(run.tcf)}{selection} "
        f"({finding.kind or finding.origin or 'input'})\n"
        f"  Source      : {source}\n"
        f"  Control file: {owner}\n"
        f"  Command     : {finding.command_text or 'Full command not provided by validator'}\n"
        f"  Reference   : {display(finding.reference)}\n"
        f"  Detail      : {detail}"
    )
    if len(group.issues) == len(indices):
        return message
    details = len({issue.finding.detail for issue in group.issues})
    columns = len({issue.finding.csv_columns for issue in group.issues})
    return (
        f"{message}\n"
        f"  Repeated references: {len(group.issues):,} findings "
        f"({details:,} distinct details; {columns:,} column selections).\n"
        "  All individual BC/boundary references are retained in the issue report; "
        "use check_tuflow_inputs.py --report for a full CSV."
    )


def _input_check_statistics(report: CommandPreflightReport) -> str:
    """Expose phase timings and separate issue, warning and coverage counts."""
    return (
        f"Input check statistics: {report.completed_runs:,}/{report.run_count:,} runs checked; "
        f"{report.affected_runs:,} affected; {len(report.issues):,} blocking findings, "
        f"{len(report.warnings):,} advisories. "
        f"Stages: parse {report.parse_seconds:.2f} s, "
        f"dependencies {report.context_seconds:.2f} s, "
        f"physical inspection {report.inventory_seconds:.2f} s. "
        f"Inventory: {report.files_examined:,} files, "
        f"{report.geopackages_examined:,} GeoPackages, "
        f"{report.csv_headers_checked:,} CSV headers, "
        f"{report.directories_scanned:,} directory scans."
    )


def _input_check_summary(report: CommandPreflightReport) -> str:
    """Describe coverage and affected runs without presenting completion as failures."""
    affected = report.affected_runs
    run_word = "run" if affected == 1 else "runs"
    if report.passed:
        return f"Input check passed for all {report.run_count:,} runs."
    if report.completed_runs == report.run_count:
        return (
            f"Input check completed for all {report.run_count:,} runs; "
            f"{affected:,} {run_word} {'has' if affected == 1 else 'have'} issues."
        )
    issue_clause = f"; {affected:,} {run_word} {'has' if affected == 1 else 'have'} issues" if affected else ""
    return f"Input check incomplete: checked {report.completed_runs:,} of {report.run_count:,} runs{issue_clause}."


class AdvisoryInputCheck:
    """At most one daemon validation of the frozen plan; never gates launching."""

    def __init__(self, plan: CommandPlan, *, check_gpkg_layers: bool = True) -> None:
        self.plan: CommandPlan = plan
        self._layers: bool = check_gpkg_layers
        self._messages: SimpleQueue[tuple[str, str]] = SimpleQueue()
        self._lock: Lock = Lock()
        self._cancel = Event()
        self.finished = Event()
        self.status = "Running"
        self._thread = Thread(target=self._work, name="tuflow-runner-preflight", daemon=True)

    def _work(self) -> None:
        try:
            from .command_preflight import check_command_plan

            # Keep upstream inspection inside this daemon. Thread-pool workers
            # are joined at interpreter exit and could hold shutdown on slow I/O.
            report: CommandPreflightReport = check_command_plan(self.plan, check_gpkg_layers=self._layers, io_workers=1)
            status: str = (
                "Passed"
                if report.passed
                else f"Issues: {len(report.issues):,} across {report.affected_runs:,} "
                f"{'run' if report.affected_runs == 1 else 'runs'}"
            )
            messages: list[tuple[str, str]] = [
                ("WARNING", _input_issue_group_message(group)) for group in group_preflight_issues(report.issues)
            ]
            messages.extend(
                ("WARNING", _input_issue_group_message(group, advisory=True))
                for group in group_preflight_issues(report.warnings)
            )
            messages.append(("INFO", _input_check_statistics(report)))
            messages.append(("SUCCESS" if report.passed else "WARNING", _input_check_summary(report)))
        except Exception as exc:  # noqa: BLE001 - advisory checks are never a launch prerequisite
            status = "Incomplete"
            messages = [("WARNING", f"Input checking unavailable or incomplete: {type(exc).__name__}: {exc}")]
        with self._lock:
            if not self._cancel.is_set():
                self.status = status
                for message in messages:
                    self._messages.put(message)
            self.finished.set()

    def start(self) -> None:
        self._thread.start()

    def drain(self) -> None:
        while True:
            try:
                level, message = self._messages.get_nowait()
            except Empty:
                break
            logger.log(level, "{}", message)

    def close(self) -> None:
        self.drain()
        with self._lock:
            if not self.finished.is_set():
                self._cancel.set()
                self.status = "Incomplete"
                logger.warning("Input checking incomplete at shutdown; no all-clear is implied.")
        self.drain()


def check_plan_only(plan: CommandPlan, *, check_gpkg_layers: bool = True, report_csv: Path | None = None) -> bool:
    """Blocking explicit preflight; failures and unavailable APIs are nonzero."""
    from .command_preflight import check_command_plan

    try:
        report = check_command_plan(plan, check_gpkg_layers=check_gpkg_layers)
    except Exception:  # noqa: BLE001 - explicit diagnostic mode returns a failed check
        logger.exception("Input checking failed or is unavailable.")
        return False
    for group in group_preflight_issues(report.issues):
        logger.warning("{}", _input_issue_group_message(group))
    for group in group_preflight_issues(report.warnings):
        logger.warning("{}", _input_issue_group_message(group, advisory=True))
    logger.info("{}", _input_check_statistics(report))
    report_saved = True
    if report_csv is not None:
        try:
            created = report.write_csv(report_csv)
            logger.info("Full per-reference preflight report: {}", created)
        except OSError as exc:
            logger.error("Preflight CSV was not created; refusing an all-clear: {}", exc)
            report_saved = False
    if not report.passed:
        logger.error("{}", _input_check_summary(report))
    elif not report_saved:
        logger.error("Input inspection passed, but required CSV reporting failed; strict preflight failed.")
    else:
        logger.success("{}", _input_check_summary(report))
    return report.passed and report_saved
