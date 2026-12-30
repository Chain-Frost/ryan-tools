"""Shared CLI boundary for tuflow-runner and editable project copies.

Only this boundary handles argument parsing, console configuration, signals
and optional chaining. Solver and Resume policy live in simulation_workflow.
"""

from __future__ import annotations

import argparse
import json
import re
import signal
import subprocess
import sys
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import contextmanager, nullcontext, redirect_stdout
from pathlib import Path
from threading import Event
from typing import NoReturn

from loguru import logger

from ..functions.loguru_helpers import configure_serial_logging, forward_standard_logging, log_settings
from ..functions.tuflow import runner_settings as params
from ..functions.tuflow import runner_user_inputs as inputs
from ..functions.wrapper_utils import add_execution_cli_arguments
from ..orchestrators.tuflow.simulation_runner import RunnerSettings, display_runner_path
from ..orchestrators.tuflow.simulation_workflow import WorkflowControls, WorkflowOutcome, run_simulation_workflow
from .tuflow_report import RunnerReport

Defaults = Mapping[str, object]


def _value(override: object, default: object) -> object:
    return default if override is None else override


def _assignment(key: str) -> Callable[[str], str]:
    """Feed named options into the same ordered list as --var, including quoted values."""
    return lambda value: f"{key}={value}"


def _cli_variables(entries: Sequence[str]) -> dict[str, list[str]]:
    """Retain first-seen key order and append values in command-line order."""
    result: dict[str, list[str]] = {}
    for entry in entries:
        key, separator, value = entry.partition("=")
        if not separator or not re.fullmatch("[es][1-9]", key, flags=re.IGNORECASE):
            msg = f"Invalid --var {entry!r}. Use e1-e9 or s1-s9, e.g. --e1 Q20 Q100 or --var e1=Q100."
            raise ValueError(msg)
        if not value.strip():
            msg = f"Supply a nonblank value for --{key.casefold()} or --var {key}=VALUE."
            raise ValueError(msg)
        result.setdefault(key.casefold(), []).append(value)
    return result


def _selection(
    args: argparse.Namespace, defaults: Defaults
) -> tuple[params.SRC, dict[str, str | list[str]], tuple[Path, ...]]:
    raw = defaults.get("RUN_VARIABLES_RAW")
    files = defaults.get("INPUT_FILES")
    cli_selection = args.var is not None or args.input_file is not None or args.tcf is not None or args.no_tcf
    if cli_selection:
        if raw is not None or files is not None:
            msg = "Set both RUN_VARIABLES_RAW and INPUT_FILES to None before selecting runs on the CLI."
            raise ValueError(msg)
        raw = _cli_variables(args.var or ())
        files = args.input_file
        mode = params.SRC.TEXTFILES if files else params.SRC.PARAMETER_PRODUCT
    else:
        mode = defaults["MODE"]
    selected = inputs.choice("MODE", _value(args.mode, mode), params.SRC)
    if args.var and selected is params.SRC.TEXTFILES:
        msg = "Use --mode both to combine event or scenario options with --input-file."
        raise ValueError(msg)
    if args.input_file and selected is params.SRC.PARAMETER_PRODUCT:
        msg = "--input-file requires textfiles or both mode."
        raise ValueError(msg)
    if selected is not params.SRC.TEXTFILES and not cli_selection and "RUN_VARIABLES_RAW" not in defaults:
        msg = "RUN_VARIABLES_RAW must be defined for generated parameter_product/both runs."
        raise ValueError(msg)
    return selected, inputs.run_variables({} if raw is None else raw), inputs.input_paths(files)


def _gpu_groups(entries: list[str] | None, default: object) -> tuple[tuple[str, ...], ...]:
    if entries is None:
        return inputs.gpu_groups(default)
    if entries == ["auto"]:
        return ()
    if any(not re.fullmatch(r"[0-9]+(?:,[0-9]+)*", entry) for entry in entries):
        msg = (
            'Use --gpu 0 1 for parallel simulations, --gpu "0,1" for one simulation on both GPUs, or --gpu auto alone.'
        )
        raise ValueError(msg)
    return inputs.gpu_groups([[f"-pu{number}" for number in entry.split(",")] for entry in entries])


def _output_stem(name: object, directory: Path, *, installed: bool) -> Path | None:
    if name is None:
        return directory / "tuflow_runner" if installed else None
    if (
        not isinstance(name, str)
        or not re.fullmatch(r"[\w-]+(?:\.[\w-]+)*", name)
        or re.match(r"(?i)^(?:CON|PRN|AUX|NUL|COM[1-9¹²³]|LPT[1-9¹²³])(?:\.|$)", name)
    ):
        msg = "BATCH_NAME must be a plain filename stem using letters, digits, dots, underscores or hyphens."
        raise ValueError(msg)
    return directory / name


def _checked_path(name: str, value: object, suffix: str) -> Path:
    path = inputs.path(name, value)
    if path.suffix.casefold() != suffix:
        msg = f"{name} must end in {suffix}, got {path!s}."
        raise ValueError(msg)
    return path


def json_enabled(args: argparse.Namespace, defaults: Defaults) -> bool:
    return _value(args.json, defaults["JSON_OUTPUT"]) is True


def compact_enabled(args: argparse.Namespace, defaults: Defaults) -> bool:
    return _value(args.compact, defaults.get("COMPACT_OUTPUT", False)) is True


def show_banner(args: argparse.Namespace, defaults: Defaults) -> bool:
    return not (json_enabled(args, defaults) or compact_enabled(args, defaults))


def should_pause(args: argparse.Namespace, defaults: Defaults) -> bool:
    """Release the signal handler, advisory checks, CSV lock and sinks before pausing."""
    configured = not args.installed and defaults["PAUSE_ON_FINISH"] is True
    return (args.pause or configured) and not args.no_pause and show_banner(args, defaults)


def settings(args: argparse.Namespace, *, wrapper_file: Path, defaults: Defaults) -> RunnerSettings:
    """Resolve only known editable fields. Preserve false and zero overrides."""
    base = _value(args.working_directory, defaults["WORKING_DIR"])
    directory = Path.cwd() if args.installed else wrapper_file.parent
    if base is not None:
        directory = inputs.path("WORKING_DIR", base).absolute()
    mode, variables, files = _selection(args, defaults)
    tcf = None if args.no_tcf else _value(args.tcf, defaults.get("TCF"))
    priority = inputs.choice(
        "COMPUTATIONAL_PRIORITY", _value(args.priority, defaults["COMPUTATIONAL_PRIORITY"]), params.PRIO
    )
    live = inputs.boolean("USE_LIVE_DASHBOARD", _value(args.live_dashboard, defaults["USE_LIVE_DASHBOARD"]))
    compact = inputs.boolean("COMPACT_OUTPUT", _value(args.compact, defaults.get("COMPACT_OUTPUT", False)))
    return RunnerSettings(
        wrapper_file=wrapper_file,
        output_stem=_output_stem(_value(args.batch_name, defaults["BATCH_NAME"]), directory, installed=args.installed),
        working_directory=directory,
        executable=_checked_path("TUFLOW_EXE", _value(args.solver_exe, defaults["TUFLOW_EXE"]), ".exe"),
        tcf=_checked_path("TCF", tcf, ".tcf") if tcf is not None else None,
        mode=mode.value,
        run_variables=variables,
        input_files=files,
        batch_commands=inputs.batch_commands(_value(args.batch_commands, defaults["BATCH_COMMANDS"])),
        priority_order=inputs.priority_order(_value(args.priority_order, defaults["PRIORITY_ORDER"])),
        gpu_devices=_gpu_groups(args.gpu, defaults["GPU_DEVICES"]),
        wait_for_available_gpu=inputs.boolean(
            "WAIT_FOR_AVAILABLE_GPU", _value(args.wait_for_available_gpu, defaults["WAIT_FOR_AVAILABLE_GPU"])
        ),
        gpu_check_interval_seconds=inputs.finite_number(
            "GPU_CHECK_INTERVAL_SECONDS",
            _value(args.gpu_check_interval, defaults["GPU_CHECK_INTERVAL_SECONDS"]),
            positive=True,
        ),
        computational_priority=priority.value,
        minimize_on_launch=inputs.boolean("MINIMIZE_ON_LAUNCH", _value(args.minimize, defaults["MINIMIZE_ON_LAUNCH"])),
        wait_time_after_run=inputs.finite_number(
            "WAIT_TIME_AFTER_RUN", _value(args.launch_delay, defaults["WAIT_TIME_AFTER_RUN"]), positive=False
        ),
        use_live_dashboard=live and not (compact or json_enabled(args, defaults)),
        compact_output=compact,
        redirect_solver_stdout=json_enabled(args, defaults),
        live_refresh_per_second=inputs.finite_number(
            "LIVE_REFRESH_PER_SECOND",
            _value(args.live_refresh_per_second, defaults["LIVE_REFRESH_PER_SECOND"]),
            positive=True,
        ),
        live_max_rows=inputs.positive_integer("LIVE_MAX_ROWS", _value(args.live_max_rows, defaults["LIVE_MAX_ROWS"])),
        monitor_progress=inputs.boolean(
            "MONITOR_PROGRESS", _value(args.monitor_progress, defaults["MONITOR_PROGRESS"])
        ),
        progress_poll_interval_seconds=inputs.finite_number(
            "PROGRESS_POLL_INTERVAL_SECONDS",
            _value(args.progress_poll_interval, defaults["PROGRESS_POLL_INTERVAL_SECONDS"]),
            positive=True,
        ),
        show_progress_diagnostics=inputs.boolean(
            "SHOW_PROGRESS_DIAGNOSTICS", _value(args.progress_diagnostics, defaults["SHOW_PROGRESS_DIAGNOSTICS"])
        ),
    )


def _controls(args: argparse.Namespace, defaults: Defaults, directory: Path) -> WorkflowControls:
    operation = inputs.choice("OPERATION", _value(args.operation, defaults["OPERATION"]), params.OP)
    report = None if args.no_preflight_report else _value(args.preflight_report, defaults["PREFLIGHT_REPORT_CSV"])
    path = None
    if report is not None:
        if operation is not params.OP.PREFLIGHT_ONLY:
            msg = "PREFLIGHT_REPORT_CSV requires preflight-only operation. No report was written."
            raise ValueError(msg)
        path = directory / inputs.path("PREFLIGHT_REPORT_CSV", report)
    if operation is params.OP.PLAN and args.export:
        msg = "A dry run cannot write commands. Use --export-only to create the command TXT."
        raise ValueError(msg)
    return WorkflowControls(
        operation=operation,
        continuation=inputs.choice(
            "CONTINUATION_MODE", _value(args.run_mode, defaults["CONTINUATION_MODE"]), params.CONT
        ),
        export_commands=inputs.boolean(
            "EXPORT_COMMANDS", _value(args.export, False if args.installed else defaults["EXPORT_COMMANDS"])
        ),
        check_inputs=inputs.boolean("CHECK_INPUTS", _value(args.preflight, defaults["CHECK_INPUTS"])),
        preflight_report_csv=path,
    )


@contextmanager
def interruption_flag() -> Generator[Event]:
    """Process-boundary signal handling; always restore the caller's handler."""
    flag = Event()
    previous = signal.getsignal(signal.SIGINT)

    def on_interrupt(_number: int, _frame: object) -> None:
        flag.set()

    signal.signal(signal.SIGINT, on_interrupt)
    try:
        yield flag
    finally:
        signal.signal(signal.SIGINT, previous)


def run_follow_up(path: Path, working_directory: Path, *, compact: bool = False) -> bool:
    target = path if path.is_absolute() else (working_directory / path).absolute()
    if not target.is_file():
        logger.error("Configured follow-up not found: {}", display_runner_path(target, working_directory))
        return False
    try:
        result = subprocess.run(  # noqa: S603 - Run the selected script with this interpreter.
            [sys.executable, str(target)],
            cwd=str(working_directory),
            check=False,
            stdout=subprocess.DEVNULL if compact else (sys.stderr if sys.stdout is sys.stderr else None),
        )
    except OSError:
        logger.exception(
            "Could not launch configured Python follow-up {}", display_runner_path(target, working_directory)
        )
        return False
    if result.returncode != 0:
        logger.error("Follow-up {} returned {}", display_runner_path(target, working_directory), result.returncode)
    return result.returncode == 0


def _log_controls(controls: WorkflowControls, *, follow_up: Path | None, level: str, pause: bool) -> None:
    log_settings(
        title="Run controls",
        values={
            "OPERATION": controls.operation.value,
            "CONTINUATION_MODE": controls.continuation.value,
            "EXPORT_COMMANDS": controls.exporting,
            "CHECK_INPUTS": controls.checking_inputs,
            "PREFLIGHT_REPORT_CSV": controls.preflight_report_csv,
            "CONSOLE_LOG_LEVEL": level,
            "PAUSE_ON_FINISH": pause,
            "NEXT_RUN_FILE": follow_up,
        },
        defaults={
            "OPERATION": "plan",
            "CONTINUATION_MODE": "resume",
            "EXPORT_COMMANDS": True,
            "CHECK_INPUTS": True,
            "PREFLIGHT_REPORT_CSV": None,
            "CONSOLE_LOG_LEVEL": "INFO",
            "PAUSE_ON_FINISH": True,
            "NEXT_RUN_FILE": None,
        },
    )


def _finish(outcome: WorkflowOutcome, follow_up: Path | None, directory: Path, *, compact: bool) -> int:
    result = outcome.batch
    if result is None:
        return outcome.exit_code
    if result.interrupted:
        if follow_up is None:
            logger.error("Batch interrupted.")
        else:
            logger.error("Batch interrupted; configured follow-up was not started.")
        return 1
    logger.log(
        "SUCCESS" if result.successful else "ERROR",
        "Batch observed {}/{} pending completions; {} previously successful skipped; {} failures.",
        len(result.outcomes),
        len(result.selected),
        outcome.skipped,
        sum(not item.successful for item in result.outcomes),
    )
    # Preserve chaining after a normal batch even if a child failed.
    if follow_up is not None and not run_follow_up(path=follow_up, working_directory=directory, compact=compact):
        return 1
    return outcome.exit_code


@forward_standard_logging("pytuflow")
def execute(args: argparse.Namespace, *, wrapper_file: Path, defaults: Defaults) -> int:
    """Run once, keeping stdout machine-readable even on planning or solver failures."""
    machine = json_enabled(args, defaults)
    compact = compact_enabled(args, defaults)
    report = RunnerReport(compact=compact)
    code = 1
    with redirect_stdout(sys.stderr) if machine else nullcontext():
        try:
            level = inputs.choice(
                "CONSOLE_LOG_LEVEL", _value(args.console_log_level, defaults["CONSOLE_LOG_LEVEL"]), params.LOG
            )
            console_level = "WARNING" if machine and args.console_log_level is None else level.value
            if compact and console_level not in {"ERROR", "CRITICAL"}:
                console_level = "WARNING"
            configure_serial_logging(
                console_log_level=console_level,
                console_sink=report.compact_console if compact else None,
                console_format="{time:HH:mm:ss} | <level>{level:<7}</level> | <level>{message}</level>",
            )
            if machine or compact:
                report.attach()
            inputs.boolean("JSON_OUTPUT", _value(args.json, defaults["JSON_OUTPUT"]))
            inputs.boolean("PAUSE_ON_FINISH", defaults["PAUSE_ON_FINISH"])
            config = settings(args, wrapper_file=wrapper_file, defaults=defaults)
            controls = _controls(args, defaults, config.working_directory)
            next_file = defaults["NEXT_RUN_FILE"]
            follow_up = _checked_path("NEXT_RUN_FILE", next_file, ".py") if next_file is not None else None
            if not compact:
                _log_controls(controls, follow_up=follow_up, level=level.value, pause=should_pause(args, defaults))
            if machine or compact:
                report.configure(config, controls, wrapper_version=str(defaults["WRAPPER_VERSION"]))
            outcome = run_simulation_workflow(config, controls, follow_up=follow_up, interruption=interruption_flag)
            code = _finish(outcome, follow_up, config.working_directory, compact=compact)
            if machine or compact:
                report.record(outcome, config)
        except (OSError, ValueError) as exc:
            code = 1
            report.error = str(exc)
            logger.error("Runner preparation or execution failed. {}", exc)
        except KeyboardInterrupt:
            code = 1
            report.error = "Runner interrupted before batch completion."
            logger.error("Runner interrupted before batch completion.")
        except Exception as exc:  # noqa: BLE001 - the CLI owns the failure exit code
            code = 1
            report.error = str(exc)
            logger.exception("Unexpected runner failure.")
        finally:
            report.detach()
    if machine or compact:
        print(report.to_json(code) if machine else report.to_text(code))
    return code


class _RunnerParser(argparse.ArgumentParser):
    """Return the usual argparse exit code with a parseable error for agents."""

    machine_errors = False
    compact_errors = False

    def error(self, message: str) -> NoReturn:
        if self.machine_errors:
            print(json.dumps({"schema_version": 1, "exit_code": 2, "error": message}))
        if self.compact_errors:
            self.exit(2, None if self.machine_errors else f"{self.prog}: {message}\n")
        super().error(message)


def parse_arguments(argv: list[str] | None = None, *, installed: bool = False) -> argparse.Namespace:
    """Parse the same flags for a copied script and the installed command."""
    parser = _RunnerParser(
        description="Plan, check, export or run TUFLOW simulations. The shipped default is a read-only preview.",
        allow_abbrev=False,
        epilog='Preview with --tcf "runs/Model_~e1~.tcf" --e1 Q20 Q100 --gpu 0 1 --dry-run --compact --json. '
        "Use --input-file runs.bat for a command list. Leave RUN_VARIABLES_RAW and INPUT_FILES at None for CLI selections.",
    )
    tokens = argv if argv is not None else sys.argv[1:]
    parser.machine_errors = "--json" in tokens
    parser.compact_errors = "--compact" in tokens
    parser.set_defaults(installed=installed)
    add_execution_cli_arguments(parser)
    parser.add_argument(
        "--mode", choices=tuple(params.SRC), help="Inferred for CLI inputs. Use both explicitly to combine sources."
    )
    parser.add_argument(
        "--input-file", type=Path, action="append", help="Inert BAT/CMD/TXT selections. Repeat in order."
    )
    variables = parser.add_argument_group(
        "Events and scenarios",
        "Combine values across keys. Repeat a key to append values. Quote a value containing spaces.",
    )
    for prefix, label in (("e", "Events"), ("s", "Scenarios")):
        for index in range(1, 10):
            key = f"{prefix}{index}"
            variables.add_argument(
                f"--{key}",
                dest="var",
                action="extend",
                nargs="+",
                type=_assignment(key),
                metavar="VALUE",
                help=f"{label} for --{prefix}1 through --{prefix}9." if index == 1 else argparse.SUPPRESS,
            )
    variables.add_argument(
        "--var",
        "--run-variable",
        action="append",
        metavar="KEY=VALUE",
        help="Alternative syntax for one value per occurrence, e.g. --var e1=Q20.",
    )
    parser.add_argument("--priority-order", help='Generated variables varying slowest first, e.g. "e3 e2 e1".')
    parser.add_argument(
        "--batch-name", help="TXT and Resume CSV stem in the working directory. Use a distinct name per model version."
    )
    parser.add_argument("--batch-commands", help='Override engine switches, e.g. --batch-commands="-b -t".')
    parser.add_argument(
        "--gpu",
        action="extend",
        nargs="+",
        metavar="SLOT",
        help='Use --gpu 0 for serial runs, --gpu 0 1 for two parallel runs, --gpu "0,1" for one run on both GPUs, '
        "or --gpu auto for one slot with automatic placement.",
    )
    parser.add_argument("--priority", type=str.upper, choices=tuple(params.PRIO), help="Child process priority.")
    parser.add_argument("--minimize", action=argparse.BooleanOptionalAction, help="Start solver windows minimized.")
    parser.add_argument(
        "--compact",
        action=argparse.BooleanOptionalAction,
        help="Show batch totals and sample failures. Hide run lists, dashboard, pause and child stdout. "
        "Combine with --json for agents. Child stderr and CSV history are preserved.",
    )
    parser.add_argument(
        "--json",
        action=argparse.BooleanOptionalAction,
        help="Print one JSON result on stdout, diagnostics on stderr. Disable pause and dashboard.",
    )
    model = parser.add_mutually_exclusive_group()
    model.add_argument("--tcf", type=Path, help="TCF for generated runs or a constraint for imported runs.")
    model.add_argument("--no-tcf", action="store_true", help="Allow multiple imported TCFs.")
    parser.add_argument("--solver-exe", type=Path, help="Override TUFLOW_EXE.")
    parser.add_argument("--run-mode", choices=("resume", "all"), help="Resume successful runs or start a new baseline.")
    parser.add_argument(
        "--preflight",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Enable/disable advisory background input checking during launches.",
    )
    operation = parser.add_mutually_exclusive_group()
    operation.add_argument(
        "--dry-run",
        dest="operation",
        action="store_const",
        const=params.OP.PLAN,
        help="Preview all selections before Resume, without writing files or launching.",
    )
    operation.add_argument(
        "--run-simulations",
        dest="operation",
        action="store_const",
        const=params.OP.RUN,
        help="Launch solver processes (licence/output risk).",
    )
    operation.add_argument(
        "--preflight-only",
        dest="operation",
        action="store_const",
        const=params.OP.PREFLIGHT_ONLY,
        help="Check inputs strictly; never launch.",
    )
    preflight_report = parser.add_mutually_exclusive_group()
    preflight_report.add_argument(
        "--preflight-report", type=Path, help="Create a NEW full per-reference CSV in preflight-only mode."
    )
    preflight_report.add_argument(
        "--no-preflight-report", action="store_true", help="Disable editable PREFLIGHT_REPORT_CSV."
    )
    operation.add_argument(
        "--export-only",
        dest="operation",
        action="store_const",
        const=params.OP.EXPORT_ONLY,
        help="Write TXT commands without launching.",
    )
    parser.add_argument(
        "--export",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Enable/disable command TXT export during run/preflight.",
    )
    parser.add_argument(
        "--live-dashboard",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Enable/disable the live progress display.",
    )
    parser.add_argument("--live-refresh-per-second", type=float, help="Override dashboard refresh rate (>0).")
    parser.add_argument("--live-max-rows", type=int, help="Maximum dashboard task rows shown at once (>=1).")
    parser.add_argument(
        "--monitor-progress",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Read TLF/HPC model times in the background while the live dashboard is enabled.",
    )
    parser.add_argument(
        "--progress-poll-interval", type=float, help="Seconds between progress log reads per active run (>0)."
    )
    parser.add_argument(
        "--progress-diagnostics",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Show/hide the latest HPC timestep and observed final mass error in Detail; retain run phase.",
    )
    parser.add_argument(
        "--launch-delay", type=float, help="Seconds between starts and after run exits (>=0; 0 disables)."
    )
    parser.add_argument(
        "--wait-for-available-gpu",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Wait for explicitly configured GPUs used by other local TUFLOW processes.",
    )
    parser.add_argument(
        "--gpu-check-interval", type=float, help="Seconds between external GPU checks while blocked (>0)."
    )
    parser.add_argument("--pause", action="store_true", help="Pause interactively at the end.")
    parsed = parser.parse_args(argv)
    if parsed.pause and parsed.no_pause:
        parser.error("--pause and --no-pause cannot be combined")
    return parsed
