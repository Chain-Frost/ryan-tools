"""Render inert batch commands and publish them without overwriting protected inputs."""

from __future__ import annotations

import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from ...functions.tuflow.command_plan import (
    CommandPlan,
    CommandPlanError,
    PlannedRun,
    is_gpu_switch,
    model_arguments,
    normalize_plan_path,
    parse_command_plan,
)
from .simulation_plan import ENGINE_SWITCHES, RunnerSettings, at_base, solver_executable


def _bat_quote(value: str, *, always: bool = False) -> str:
    # Double quotes protect CMD operators in data arguments. Percent/delayed
    # expansion, embedded quotes and caret expressions remain unsupported.
    if not value or any(char in value for char in '\r\n"%!^'):
        message = f"Cannot safely represent BAT argument {value!r}"
        raise CommandPlanError(message)
    if always or any(char.isspace() or char in "&|<>()" for char in value):
        return f'"{value}"'
    return value


def logical_signature(run: PlannedRun, settings: RunnerSettings) -> tuple[object, ...]:
    # Source text can omit/reposition the TCF and normalize parent components.
    # Compare effective inputs without changing user-supplied launch spellings.
    return (
        normalize_plan_path(run.tcf),
        normalize_plan_path(run.working_directory),
        normalize_plan_path(at_base(settings.executable, settings.working_directory)),
        model_arguments(run),
    )


def render_batch_commands(plan: CommandPlan, settings: RunnerSettings, *, destination: Path) -> str:
    """Render Windows batch syntax for a command TXT and verify every run.

    A shared TUFLOW_EXE and BCMD are editable. TCF[_N] and additional executable
    variables retain different models and solvers rather than replacing them.
    START hints are deliberately regenerated from the runner's priority policy.
    """
    if not plan.runs:
        message = "Cannot export an empty batch"
        raise CommandPlanError(message)
    tcfs = tuple(dict.fromkeys(str(run.tcf) for run in plan.runs))
    exes = tuple(dict.fromkeys(solver_executable(run, settings) for run in plan.runs))
    tcf_names = {value: ("TCF" if len(tcfs) == 1 else f"TCF_{i}") for i, value in enumerate(tcfs, 1)}
    exe_names = {value: ("TUFLOW_EXE" if i == 1 else f"TUFLOW_EXE_{i}") for i, value in enumerate(exes, 1)}
    arguments = [model_arguments(run) for run in plan.runs]
    # Only factor common *leading engine switches*. Event/scenario values remain
    # visible on each START line even if they happen to match.
    common: list[str] = []
    if arguments:
        for column in zip(*arguments, strict=False):
            if len(set(column)) == 1 and (column[0].casefold() in ENGINE_SWITCHES or is_gpu_switch(column[0])):
                common.append(column[0])
            else:
                break
    priority = settings.computational_priority.upper()
    switch = f"/{priority} "
    minimized = "/MIN " if settings.minimize_on_launch else ""
    result = ["@echo off", "REM Edited values below apply to every matching START row."]
    for value, name in exe_names.items():
        result.append(f'set "{name}={value}"')
    result.append(f'set "BCMD={" ".join(common) if common else " "}"')
    for value, name in tcf_names.items():
        result.append(f'set "{name}={value}"')
    result.append("")
    for run, args in zip(plan.runs, arguments, strict=True):
        cwd = _bat_quote(str(run.working_directory), always=True)
        exe_var = exe_names[solver_executable(run, settings)]
        tcf_var = tcf_names[str(run.tcf)]
        remaining = " ".join(_bat_quote(token) for token in args[len(common) :])
        result.append(
            f'START /D {cwd} {switch}{minimized}/WAIT "" "%{exe_var}%" %BCMD% {remaining} "%{tcf_var}%"'.rstrip()
        )
    result.append("")
    result.append("REM Commands are ordered; repeated equivalent model selections were removed.")
    text = "\r\n".join(result) + "\r\n"
    exported = parse_command_plan(
        text,
        source=destination.absolute(),
        initial_directory=settings.working_directory,
        # Match normal .txt import semantics: these are inert Python launch
        # selections, so a UNC cwd does not require a CMD drive mapping.
        syntax="commands",
    )
    original = tuple(logical_signature(run, settings) for run in plan.runs)
    roundtrip = tuple(logical_signature(run, settings) for run in exported.runs)
    if original != roundtrip:
        message = "BAT export/reparse changed executable, TCF, cwd, model switches or occurrence order"
        raise CommandPlanError(message)
    return text


def _protected_export_paths(plan: CommandPlan, settings: RunnerSettings) -> tuple[Path, ...]:
    wrapper = settings.wrapper_file.absolute()
    history = settings.history_path
    return tuple(
        dict.fromkeys(
            (
                wrapper,
                history,
                *(Path(str(source)) for source in plan.source_files),
                *(at_base(source, settings.working_directory) for source in settings.input_files),
                *(Path(str(run.tcf)) for run in plan.runs),
                *(
                    at_base(Path(solver_executable(run, settings)), Path(str(run.working_directory)))
                    for run in plan.runs
                ),
            )
        )
    )


def _check_export_target(target: Path, protected: tuple[Path, ...]) -> None:
    if target.is_symlink():
        message = f"Refusing to overwrite a symbolic-link command output: {target}"
        raise CommandPlanError(message)
    # Physical resolution is deliberate here: replacement must not follow a
    # parent junction/symlink onto a protected source, wrapper, model or CSV.
    physical_target = target.resolve()
    for source in protected:
        if physical_target == source.resolve() or (target.exists() and source.exists() and target.samefile(source)):
            message = f"Refusing to overwrite a protected input, wrapper or history file: {source}"
            raise CommandPlanError(message)
    if target.is_dir():
        message = f"Command output is a directory, not a TXT file: {target}"
        raise CommandPlanError(message)


def export_batch_commands(plan: CommandPlan, settings: RunnerSettings, destination: Path) -> Path:
    """Atomically refresh a .txt export without overwriting any known input.

    The full plan is rendered and reparsed before replacement. A failed render,
    write or replace leaves the previous export intact. Temporary siblings are
    removed on success and failure; no backup or output directory is created.
    """
    target = at_base(destination, settings.working_directory)
    if target.suffix.casefold() != ".txt":
        message = "Command exports require a .txt filename to prevent accidental batch execution"
        raise CommandPlanError(message)
    protected = _protected_export_paths(plan, settings)
    _check_export_target(target, protected)
    content = render_batch_commands(plan, settings, destination=target)
    temporary: Path | None = None
    try:
        with NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="",
            dir=target.parent,
            prefix=f".{target.name}.",
            suffix=".tmp",
            delete=False,
        ) as output:
            temporary = Path(output.name)
            output.write(content)
            output.flush()
            os.fsync(output.fileno())
        # Recheck immediately before replacement in case filesystem aliases
        # changed while the temporary export was being written.
        _check_export_target(target, protected)
        temporary.replace(target)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return target
