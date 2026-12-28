"""Resolve runner settings and build immutable, ordered TUFLOW plans."""

from __future__ import annotations

import itertools
import math
import os
import re
import shlex
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path, PurePath
from typing import Literal, TypeAlias

from loguru import logger

from ...functions.loguru_helpers import log_settings
from ...functions.tuflow.command_plan import (
    CommandPlan,
    CommandPlanError,
    DirectoryRequirement,
    PlannedRun,
    deduplicate_plan,
    is_gpu_switch,
    model_arguments,
    read_command_plans,
    validate_run_arguments,
)

_FLAG = re.compile(r"[es][1-9]", re.IGNORECASE)
_PRIORITY = frozenset({"LOW", "BELOWNORMAL", "NORMAL", "ABOVENORMAL", "HIGH", "REALTIME"})
ENGINE_SWITCHES = frozenset({"-b", "-x", "-t", "-nlc"})
RunMode: TypeAlias = Literal["parameter_product", "textfiles", "both"]


def _empty_run_variables() -> dict[str, str | Sequence[str]]:
    return {}


@dataclass(frozen=True, slots=True)
class RunnerSettings:
    """Effective settings supplied by the human-editable Python wrapper.

    Relative paths are interpreted against working_directory, not cwd or the
    location of the library. A None TCF permits imported multi-model batches.
    Python batch_commands replaces imported engine/GPU switches during planning.
    BAT/TXT input never controls executable, child cwd, process scheduling or GPU.
    Runtime GPU groups and process priority control the launched children.
    """

    wrapper_file: Path
    working_directory: Path
    executable: Path
    tcf: Path | None
    run_variables: Mapping[str, str | Sequence[str]] = field(default_factory=_empty_run_variables)
    input_files: tuple[Path, ...] = ()
    mode: RunMode = "parameter_product"
    batch_commands: str = "-b"
    priority_order: str | None = None
    gpu_devices: tuple[tuple[str, ...], ...] = ()
    wait_for_available_gpu: bool = True
    gpu_check_interval_seconds: float = 60.0
    computational_priority: str = "LOW"
    minimize_on_launch: bool = True
    wait_time_after_run: float = 2.0
    use_live_dashboard: bool = True
    live_refresh_per_second: float = 1.0
    live_max_rows: int = 10
    monitor_progress: bool = True
    progress_poll_interval_seconds: float = 10.0
    show_progress_diagnostics: bool = True
    output_stem: Path | None = None
    redirect_solver_stdout: bool = False
    compact_output: bool = False

    @property
    def history_path(self) -> Path:
        """Give each named batch an independent Resume history."""
        stem = self.output_stem or self.wrapper_file.with_suffix("")
        return stem.absolute().with_name(f"{stem.name}_runs.csv")

    @property
    def export_path(self) -> Path:
        """Keep named exports and histories together even for dotted batch names."""
        stem = self.output_stem or self.wrapper_file.with_suffix("")
        return stem.absolute().with_name(f"{stem.name}.txt")


def at_base(path: Path, base: Path) -> Path:
    return path if path.is_absolute() else (base / path).absolute()


def _is_valid_gpu_flag(flag: object) -> bool:
    """Check untrusted runtime GPU values even if the caller is type-annotated."""
    return isinstance(flag, str) and is_gpu_switch(flag)


def _validate_gpu_groups(groups: tuple[tuple[str, ...], ...]) -> None:
    """Reject malformed or shared GPU assignments before any export/launch."""
    assigned_gpu_ids: set[int] = set()
    for group in groups:
        if not group or any(not _is_valid_gpu_flag(flag) for flag in group):
            message = (
                f"Invalid GPU group in GPU_DEVICES: {group!r}. Use '-pu0' or "
                "['-pu0', '-pu1'] for separate slots; [['-pu0', '-pu1']] for one multi-GPU slot."
            )
            raise CommandPlanError(message)
        group_ids = [int(flag[3:]) for flag in group]
        if len(set(group_ids)) != len(group_ids) or assigned_gpu_ids.intersection(group_ids):
            message = f"Duplicate GPU identifiers in GPU_DEVICES GPU groups: {group!r}"
            raise CommandPlanError(message)
        assigned_gpu_ids.update(group_ids)


def _validate_gpu_wait_settings(settings: RunnerSettings) -> None:
    """Validate optional GPU-scheduling controls independently of plan complexity."""
    if type(settings.wait_for_available_gpu) is not bool:
        message = "WAIT_FOR_AVAILABLE_GPU must be True or False"
        raise CommandPlanError(message)
    if not math.isfinite(settings.gpu_check_interval_seconds) or settings.gpu_check_interval_seconds <= 0:
        message = "GPU_CHECK_INTERVAL_SECONDS must be a finite positive number"
        raise CommandPlanError(message)


def _validate_progress_settings(settings: RunnerSettings) -> None:
    """Reject invalid observation controls before any exports or launches."""
    if type(settings.monitor_progress) is not bool:
        message = "MONITOR_PROGRESS must be True or False"
        raise CommandPlanError(message)
    if type(settings.show_progress_diagnostics) is not bool:
        message = "SHOW_PROGRESS_DIAGNOSTICS must be True or False"
        raise CommandPlanError(message)
    if (
        type(settings.progress_poll_interval_seconds) not in (int, float)
        or not math.isfinite(settings.progress_poll_interval_seconds)
        or settings.progress_poll_interval_seconds <= 0
    ):
        message = "PROGRESS_POLL_INTERVAL_SECONDS must be a finite positive number"
        raise CommandPlanError(message)


def _validate_settings(settings: RunnerSettings) -> tuple[str, ...]:
    if settings.mode not in {"parameter_product", "textfiles", "both"}:
        message = f"Invalid runner mode: {settings.mode}"
        raise CommandPlanError(message)
    if settings.computational_priority.upper() not in _PRIORITY:
        message = f"Unsupported process priority: {settings.computational_priority}"
        raise CommandPlanError(message)
    if settings.wait_time_after_run < 0 or settings.live_refresh_per_second <= 0:
        message = "Launch delay must be nonnegative and dashboard refresh must be positive"
        raise CommandPlanError(message)
    if type(settings.live_max_rows) is not int or settings.live_max_rows < 1:
        message = "Dashboard row limit must be a positive integer (>=1)"
        raise CommandPlanError(message)
    _validate_gpu_wait_settings(settings)
    _validate_progress_settings(settings)
    if not settings.working_directory.is_absolute():
        message = "The configured working directory must be absolute"
        raise CommandPlanError(message)
    _validate_gpu_groups(settings.gpu_devices)
    try:
        switches = shlex.split(settings.batch_commands, posix=True)
    except ValueError as exc:
        message = f"Invalid batch_commands quoting: {exc}"
        raise CommandPlanError(message) from exc
    if any(token not in ENGINE_SWITCHES and not is_gpu_switch(token) for token in switches):
        message = "batch_commands supports only TUFLOW engine switches (-b, -x, -t, -nlc, -puN)"
        raise CommandPlanError(message)
    if settings.mode in {"textfiles", "both"} and not settings.input_files:
        message = "Input BAT/text files are required for textfiles/both mode"
        raise CommandPlanError(message)
    return tuple(switches)


def _required_tcf_flags(tcf: PurePath) -> set[str]:
    """Validate TCF filename syntax, not physical file existence."""
    if tcf.suffix.casefold() != ".tcf":
        message = f"TCF must end in .tcf, got {tcf!s}"
        raise CommandPlanError(message)
    name = tcf.name
    if name.count("~") % 2:
        message = f"TCF filename has an unpaired ~ in {name!r}; use ~e1~ or ~s1~."
        raise CommandPlanError(message)
    placeholders = re.findall(r"~([^~]*)~", name)
    for flag in placeholders:
        if _FLAG.fullmatch(flag) is None:
            message = f"Invalid TCF filename placeholder ~{flag}~ in {name!r}; use ~e1~..~e9~ or ~s1~..~s9~."
            raise CommandPlanError(message)
    return {flag.casefold() for flag in placeholders}


def _check_tcf_flags(tcf: PurePath, pairs: tuple[tuple[str, str], ...]) -> None:
    """Ensure each TCF filename placeholder has a supplied -eN/-sN value."""
    missing = _required_tcf_flags(tcf) - {key.casefold() for key, _ in pairs}
    if missing:
        example = " ".join(f"-{key} VALUE" for key in sorted(missing))
        message = (
            f"TCF {tcf.name!r} requires missing event/scenario flags {sorted(missing)}. "
            f"Add {example} to RUN_VARIABLES_RAW or the imported BAT/TXT command."
        )
        raise CommandPlanError(message)


def _warn_unusual_flag_values(plan: CommandPlan) -> None:
    """Warn about individual event/scenario values containing spaces or underscores."""
    reported: set[tuple[str, str, str]] = set()
    for run in plan.runs:
        for flag, value in run.flag_pairs:
            for character, description in ((" ", "a space (' ')"), ("_", "an underscore ('_')")):
                signature = (flag.casefold(), value, character)
                if character not in value or signature in reported:
                    continue
                logger.warning(
                    "Are you sure you want to include {} character in your variable names: -{}? Value: {!r}",
                    description,
                    flag,
                    value,
                )
                reported.add(signature)


def _flags(settings: RunnerSettings) -> tuple[tuple[str, tuple[str, ...]], ...]:
    result: list[tuple[str, tuple[str, ...]]] = []
    for key, raw in settings.run_variables.items():
        if _FLAG.fullmatch(key) is None:
            message = f"Invalid generated event/scenario key: {key!r}"
            raise CommandPlanError(message)
        values = tuple(raw.split() if isinstance(raw, str) else (str(value).strip() for value in raw))
        values = tuple(value for value in values if value)
        if not values:
            message = f"RUN_VARIABLES_RAW[{key!r}] is empty. Remove this key instead of leaving a blank value."
            raise CommandPlanError(message)
        result.append((key.casefold(), values))
    if settings.priority_order:
        order = settings.priority_order.split()
        result.sort(key=lambda pair: order.index(pair[0]) if pair[0] in order else len(order))
    return tuple(result)


def _generated_plan(settings: RunnerSettings, batch: tuple[str, ...]) -> CommandPlan:
    if settings.tcf is None:
        message = (
            "Generated parameter-product runs require a TCF. Set TCF or supply --tcf, or import runs with --input-file."
        )
        raise CommandPlanError(message)
    base = settings.working_directory
    tcf = at_base(settings.tcf, base)
    exe = str(at_base(settings.executable, base))
    variables = _flags(settings)
    required = _required_tcf_flags(tcf)
    present = {key for key, _ in variables}
    if missing := required - present:
        example = ", ".join(f"{key!r}: 'VALUE'" for key in sorted(missing))
        options = " ".join(f"--{key} VALUE" for key in sorted(missing))
        message = (
            f"TCF {tcf.name!r} requires missing generated flags {sorted(missing)}. "
            f"Supply {options} or add {example} to RUN_VARIABLES_RAW."
        )
        raise CommandPlanError(message)
    source = settings.wrapper_file.absolute()
    runs: list[PlannedRun] = []
    for number, values in enumerate(itertools.product(*(v for _, v in variables)), 1):
        pairs = tuple((key, value) for (key, _), value in zip(variables, values, strict=True))
        args = (*batch, *(token for key, value in pairs for token in (f"-{key}", value)), str(tcf))
        validate_run_arguments(args)
        runs.append(PlannedRun(number, source, 0, 0, tcf, base, pairs, args, exe))
    return CommandPlan(source, tuple(runs), (DirectoryRequirement(base, 0, source),), 0, "commands", (source,))


def prepare_plan(settings: RunnerSettings) -> CommandPlan:
    """Finish every source and TCF consistency check before any side effects.

    Imported files are first, then generated combinations. Both remain one
    immutable ordered plan, including intentional duplicate occurrences.
    """
    batch = _validate_settings(settings)
    plans: list[CommandPlan] = []
    if settings.mode in {"textfiles", "both"}:
        sources = tuple(at_base(file, settings.working_directory) for file in settings.input_files)
        imported = read_command_plans(
            sources,
            initial_directory=settings.working_directory,
            configuration_directory=settings.working_directory,
            fallback_tcf=str(settings.tcf) if settings.tcf is not None else None,
            environment=dict(os.environ),
            # Every source extension is inert model-selection data for Python.
            # Its configured UNC cwd does not need CMD temporary drive mapping.
            syntax="commands",
        )
        runs: list[PlannedRun] = []
        for run in imported.runs:
            arguments = (*batch, *model_arguments(run, include_gpu=False, include_batch=False), str(run.tcf))
            validate_run_arguments(arguments)
            _check_tcf_flags(run.tcf, run.flag_pairs)
            # Source START, executable, and CD declarations are parsed as data,
            # never run or replayed. The Python settings own actual launches.
            runs.append(
                replace(
                    run,
                    arguments=arguments,
                    executable=str(at_base(settings.executable, settings.working_directory)),
                    working_directory=settings.working_directory,
                )
            )
        plans.append(
            replace(
                imported,
                runs=tuple(runs),
                directories=(DirectoryRequirement(settings.working_directory, 0, settings.wrapper_file),),
            )
        )
        logger.info("Imported selections ignore source executable, launch directory, engine and GPU switches.")
    if settings.mode in {"parameter_product", "both"}:
        plans.append(_generated_plan(settings, batch))
    combined = tuple(replace(run, index=i) for i, run in enumerate((run for plan in plans for run in plan.runs), 1))
    if not combined:
        message = "No simulations were selected"
        raise CommandPlanError(message)
    result = deduplicate_plan(
        CommandPlan(
            source=plans[0].source,
            runs=combined,
            directories=(DirectoryRequirement(settings.working_directory, 0, settings.wrapper_file),),
            ignored_statements=sum(plan.ignored_statements for plan in plans),
            syntax=plans[0].syntax if len(plans) == 1 else "mixed",
            source_files=tuple(source for plan in plans for source in plan.source_files),
            duplicates_dropped=sum(plan.duplicates_dropped for plan in plans),
            ignored_exclamations=tuple(ignored for plan in plans for ignored in plan.ignored_exclamations),
        )
    )
    if result.duplicates_dropped:
        logger.warning("Discarded {} duplicate TUFLOW selections, keeping the first.", result.duplicates_dropped)
    if result.ignored_exclamations:
        count = sum(ignored.count for ignored in result.ignored_exclamations)
        logger.warning(
            "Ignored {} literal '!' character(s) across {} source line(s); planned runs and outputs may be wrong.",
            count,
            len(result.ignored_exclamations),
        )
        for ignored in result.ignored_exclamations:
            logger.warning(
                "Ignored {} '!' character(s) at {}:{}.",
                ignored.count,
                display_runner_path(ignored.source, settings.working_directory),
                ignored.line,
            )
    _warn_unusual_flag_values(result)
    if not settings.compact_output:
        _log_plan_preview(result, settings)
    return result


def _log_plan_preview(plan: CommandPlan, settings: RunnerSettings) -> None:
    """Restore the startup settings and complete selection list before execution."""
    values: tuple[tuple[str, object], ...] = (
        ("WRAPPER", settings.wrapper_file),
        ("WORKING_DIR", settings.working_directory),
        ("TCF", settings.tcf),
        ("TUFLOW_EXE", settings.executable),
        ("MODE", settings.mode),
        ("INPUT_FILES", settings.input_files),
        ("RUN_VARIABLES", settings.run_variables),
        ("BATCH_COMMANDS", settings.batch_commands),
        ("PRIORITY_ORDER", settings.priority_order),
        ("GPU_DEVICES", settings.gpu_devices or "automatic placement"),
        ("WAIT_FOR_AVAILABLE_GPU", settings.wait_for_available_gpu),
        ("GPU_CHECK_INTERVAL_SECONDS", settings.gpu_check_interval_seconds),
        ("CONCURRENT_SLOTS", len(settings.gpu_devices) or 1),
        ("COMPUTATIONAL_PRIORITY", settings.computational_priority),
        ("MINIMIZE_ON_LAUNCH", settings.minimize_on_launch),
        ("WAIT_TIME_AFTER_RUN (seconds)", settings.wait_time_after_run),
        ("USE_LIVE_DASHBOARD", settings.use_live_dashboard),
        ("LIVE_REFRESH_PER_SECOND", settings.live_refresh_per_second),
        ("LIVE_MAX_ROWS", settings.live_max_rows),
        ("MONITOR_PROGRESS", settings.monitor_progress),
        ("PROGRESS_POLL_INTERVAL_SECONDS", settings.progress_poll_interval_seconds),
        ("SHOW_PROGRESS_DIAGNOSTICS", settings.show_progress_diagnostics),
    )
    baseline = RunnerSettings(
        wrapper_file=settings.wrapper_file,
        working_directory=settings.working_directory,
        executable=settings.executable,
        tcf=settings.tcf,
    )
    defaults: dict[str, object] = {
        name: getattr(baseline, name.lower())
        for name in (
            "MODE",
            "INPUT_FILES",
            "RUN_VARIABLES",
            "BATCH_COMMANDS",
            "PRIORITY_ORDER",
            "COMPUTATIONAL_PRIORITY",
            "MINIMIZE_ON_LAUNCH",
            "USE_LIVE_DASHBOARD",
            "LIVE_REFRESH_PER_SECOND",
            "LIVE_MAX_ROWS",
            "WAIT_FOR_AVAILABLE_GPU",
            "GPU_CHECK_INTERVAL_SECONDS",
            "MONITOR_PROGRESS",
            "PROGRESS_POLL_INTERVAL_SECONDS",
            "SHOW_PROGRESS_DIAGNOSTICS",
        )
    }
    defaults.update(
        {
            "GPU_DEVICES": "automatic placement",
            "CONCURRENT_SLOTS": 1,
            "WAIT_TIME_AFTER_RUN (seconds)": baseline.wait_time_after_run,
        }
    )
    log_settings("Runner settings", dict(values), defaults)
    logger.info(
        "Simulation plan: {} unique runs, {} duplicates discarded (before Resume filtering; GPU slots assigned at launch).",
        len(plan.runs),
        plan.duplicates_dropped,
    )
    for run in plan.runs:
        source = display_runner_path(run.source, settings.working_directory)
        if run.line_start:
            source += f":{run.line_start}"
            if run.line_end != run.line_start:
                source += f"-{run.line_end}"
        command = subprocess.list2cmdline(
            [*model_arguments(run, include_gpu=False), display_runner_path(run.tcf, settings.working_directory)]
        )
        logger.info("Run {:03d}: {} | source {}", run.index, command, source)


def solver_executable(run: PlannedRun, settings: RunnerSettings) -> str:
    """Never use an executable path supplied by an imported BAT/TXT file."""
    del run
    return str(at_base(settings.executable, settings.working_directory))


def validate_launch_executable(plan: CommandPlan, settings: RunnerSettings) -> None:
    """Verify the Python-selected solver before CSV RESET/START writes.

    Only actual execution invokes this. Export and explicit input checking
    remain usable without a solver. Refuse Windows batch/script launchers.
    """
    if not plan.runs:
        message = "No simulations were selected"
        raise CommandPlanError(message)
    executable = Path(solver_executable(plan.runs[0], settings))
    if os.name == "nt" and executable.suffix.casefold() != ".exe":
        message = f"Python TUFLOW_EXE must be an .exe, not a shell script: {executable}"
        raise CommandPlanError(message)
    if not executable.is_file():
        message = f"Configured Python TUFLOW_EXE does not exist: {executable}"
        raise CommandPlanError(message)


def launch_command(run: PlannedRun, settings: RunnerSettings, group: tuple[str, ...]) -> list[str]:
    return [solver_executable(run, settings), *model_arguments(run, include_gpu=False), *group, str(run.tcf)]


def display_runner_path(value: str | PurePath, base: Path) -> str:
    """Show project-relative paths without dereferencing links or changing I/O paths."""
    filename, separator, layer = str(value).partition(" >> ")
    path = Path(filename)
    try:
        shown = str(path.relative_to(base.absolute())) if path.is_absolute() else str(path)
    except ValueError:
        shown = str(path)
    return f"{shown}{separator}{layer}"
