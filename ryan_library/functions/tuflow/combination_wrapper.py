"""Shared settings and process-boundary helpers for copied TUFLOW combination scripts."""

import json
import os
import sys
from argparse import ArgumentParser, BooleanOptionalAction, Namespace
from collections.abc import Callable, Collection
from contextlib import nullcontext, redirect_stdout
from dataclasses import dataclass, replace
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from time import monotonic
from typing import Literal, NotRequired, Protocol, TypedDict, Unpack

from ...classes.suffixes_and_dtypes import SuffixesConfig
from ..live_dashboard import validate_dashboard_settings
from ..loguru_helpers import normalize_log_level
from ..wrapper_utils import (
    add_common_cli_arguments,
    add_export_mode_cli_argument,
    parse_common_cli_arguments,
    pause_console,
    print_wrapper_banner,
)
from .tuflow_common import CombinationRun, collect_files
from .wrapper_helpers import normalize_data_types, validate_discovery_settings

ExportMode = Literal["excel", "parquet", "both"]


class _WorkflowArguments(TypedDict):
    paths_to_process: list[Path]
    include_data_types: list[str]
    locations_to_include: Collection[str] | None
    use_live_dashboard: bool
    live_refresh_per_second: float
    live_max_rows: int
    console_log_level: str | None
    log_file: str | None
    file_log_level: str
    export_mode: ExportMode
    run_details: NotRequired[CombinationRun]


class CombinationWorkflow(Protocol):
    def __call__(
        self,
        *,
        paths_to_process: list[Path],
        include_data_types: list[str],
        locations_to_include: Collection[str] | None,
        use_live_dashboard: bool,
        live_refresh_per_second: float,
        live_max_rows: int,
        console_log_level: str | None,
        log_file: str | None,
        file_log_level: str,
        export_mode: ExportMode,
        output_dir: Path | None = None,
        run_details: CombinationRun | None = None,
    ) -> bool: ...


class ChangeDirectory(Protocol):
    def __call__(self, *, target_dir: Path) -> bool: ...


class CombinationOverrides(TypedDict, total=False):
    """Optional keyword settings accepted by existing Python callers."""

    console_log_level: str | None
    include_data_types: tuple[str, ...] | None
    locations_to_include: tuple[str, ...] | None
    paths_to_process: tuple[Path, ...] | None
    working_directory: Path | None
    live_max_rows: int | None
    live_refresh_per_second: float | None
    use_live_dashboard: bool | None
    log_file: Path | None
    file_log_level: str | None
    export_mode: ExportMode | None
    output_directory: Path | None
    dry_run: bool | None
    json_summary: bool | None


@dataclass(frozen=True)
class CombinationSettings:
    working_directory: Path
    paths_to_process: Collection[Path]
    include_data_types: Collection[str]
    locations_to_include: Collection[str]
    use_live_dashboard: bool
    live_refresh_per_second: float
    live_max_rows: int
    console_log_level: str | None
    log_file: Path | None
    file_log_level: str
    export_mode: ExportMode
    dry_run: bool
    json_summary: bool
    output_directory: Path | None = None


@dataclass(frozen=True)
class CombinationWrapper:
    title: str
    source: str
    file: Path
    version: str
    accepted_data_types: frozenset[str]
    supports_output_directory: bool = False

    def parse_arguments(self) -> Namespace:
        """Parse supported overrides with the same defaults as an edited project copy."""
        parser = ArgumentParser(
            description=f"{self.title}. Command-line arguments override editable wrapper settings.",
            epilog=rf"Example: python {self.file.name} --working-directory C:\Model\results --dry-run --json",
        )
        add_common_cli_arguments(parser)
        add_export_mode_cli_argument(parser)
        parser.add_argument(
            "--paths-to-process",
            nargs="+",
            type=Path,
            metavar="PATH",
            help="Input directory roots relative to working directory.",
        )
        if self.supports_output_directory:
            parser.add_argument("--output-directory", type=Path, help="Export folder, relative to working directory.")
        parser.add_argument("--log-file", type=Path, help="Optional detailed log file relative to working directory.")
        parser.add_argument("--file-log-level", help="File sink severity, e.g. DEBUG.")
        parser.add_argument(
            "--dry-run",
            action=BooleanOptionalAction,
            default=None,
            help="Discover matching inputs without opening result tables, exporting, or creating a log file.",
        )
        parser.add_argument(
            "--json",
            action=BooleanOptionalAction,
            default=None,
            help="Write a single JSON summary to stdout and suppress banners, dashboards and pauses.",
        )
        return parser.parse_args()

    def cli(self, main: Callable[..., int], *, json_summary: bool, pause: bool) -> int:
        """Apply CLI overrides and handle the optional interactive pause once."""
        args = self.parse_arguments()
        options = parse_common_cli_arguments(args)
        result = main(
            console_log_level=options.console_log_level,
            include_data_types=options.data_types,
            locations_to_include=options.locations_to_include,
            paths_to_process=tuple(args.paths_to_process) if args.paths_to_process is not None else None,
            working_directory=options.working_directory,
            live_max_rows=options.live_max_rows,
            live_refresh_per_second=options.live_refresh_per_second,
            use_live_dashboard=options.use_live_dashboard,
            log_file=options.log_file,
            file_log_level=options.file_log_level,
            export_mode=args.export_mode,
            dry_run=args.dry_run,
            json_summary=args.json,
            output_directory=getattr(args, "output_directory", None),
        )
        self.finish(
            json_summary=json_summary if args.json is None else args.json,
            pause_on_finish=pause if options.pause_on_finish is None else options.pause_on_finish,
        )
        return result

    def finish(self, *, json_summary: bool, pause_on_finish: bool) -> None:
        """Display the closing banner and allow the configured interactive pause."""
        if not json_summary:
            self._banner(leading_blank_line=True)
            if pause_on_finish:
                pause_console()

    def _banner(self, *, leading_blank_line: bool = False) -> None:
        print_wrapper_banner(
            wrapper_source=self.source,
            wrapper_file=self.file,
            wrapper_version=self.version,
            leading_blank_line=leading_blank_line,
        )

    def run(
        self,
        settings: CombinationSettings,
        *,
        workflow: CombinationWorkflow,
        change_directory: ChangeDirectory,
        **overrides: Unpack[CombinationOverrides],
    ) -> int:
        """Resolve paths, perform the requested operation and report an exit status."""
        settings = replace(settings, **{key: value for key, value in overrides.items() if value is not None})
        started = monotonic()
        details = CombinationRun()
        effective: dict[str, object] = {}
        error: str | None = None
        exit_code = 0
        if not settings.json_summary:
            self._banner()
        try:
            original_directory = Path.cwd()
            working, output, kwargs = _resolve_settings(settings, original_directory)
            effective = {
                "working_directory": str(working),
                "input_roots": [str(path) for path in kwargs["paths_to_process"]],
                "data_types": kwargs["include_data_types"],
                "locations": kwargs["locations_to_include"] or (),
                "output_directory": str(output or working),
                "export_mode": kwargs["export_mode"],
                "use_live_dashboard": kwargs["use_live_dashboard"],
                "live_refresh_per_second": kwargs["live_refresh_per_second"],
                "live_max_rows": kwargs["live_max_rows"],
                "console_log_level": kwargs["console_log_level"]
                or ("SUCCESS" if kwargs["use_live_dashboard"] else "INFO"),
                "log_file": kwargs["log_file"],
                "file_log_level": kwargs["file_log_level"],
            }
            if settings.dry_run:
                # Another CLI in the same process can leave a console sink on stdout.
                with redirect_stdout(sys.stderr) if settings.json_summary else nullcontext():
                    details.discovered = self._preview(working, kwargs, quiet=settings.json_summary)
            elif not self._execute(
                workflow,
                change_directory,
                working,
                original_directory,
                output,
                kwargs,
                details if settings.json_summary else None,
            ):
                exit_code = 1
                error = "One or more inputs could not be processed."
        except KeyboardInterrupt:
            error = "Interrupted."
            exit_code = 130
        except Exception as exc:  # noqa: BLE001 - wrapper converts workflow failures to an exit code
            error = str(exc)
            exit_code = 1
        if settings.json_summary:
            self._print_summary(settings.dry_run, exit_code, error, details, effective, elapsed=monotonic() - started)
        elif error is not None:
            print(f"{self.title}: {error}", file=sys.stderr)
        return exit_code

    def _preview(self, working: Path, kwargs: _WorkflowArguments, *, quiet: bool) -> int:
        if not working.is_dir():
            msg = f"Working directory does not exist or is not a directory: {working}"
            raise NotADirectoryError(msg)
        roots = kwargs["paths_to_process"]
        data_types, _ = normalize_data_types(kwargs["include_data_types"], (), self.accepted_data_types)
        validate_discovery_settings(
            paths_to_process=roots,
            selected_data_types=data_types,
            accepted_data_types=self.accepted_data_types,
            context=self.title,
        )
        inputs = collect_files(roots, data_types, SuffixesConfig.get_instance())
        if not quiet:
            print(f"{self.title}: {len(inputs)} matching input file(s).")
            for path in sorted(inputs):
                print(path)
        return len(inputs)

    def _execute(
        self,
        workflow: CombinationWorkflow,
        change_directory: ChangeDirectory,
        working: Path,
        original_directory: Path,
        output: Path | None,
        kwargs: _WorkflowArguments,
        details: CombinationRun | None,
    ) -> bool:
        if details is not None:
            kwargs["run_details"] = details
        with redirect_stdout(sys.stderr) if details is not None else nullcontext():
            try:
                if details is not None:
                    os.chdir(working)
                elif not change_directory(target_dir=working):
                    msg = f"Cannot enter working directory: {working}"
                    raise NotADirectoryError(msg)
                succeeded = workflow(output_dir=output or working, **kwargs)
                return succeeded is not False
            finally:
                if Path.cwd() != original_directory:
                    os.chdir(original_directory)

    def _print_summary(
        self,
        dry_run: bool,
        exit_code: int,
        error: str | None,
        details: CombinationRun,
        effective: dict[str, object],
        *,
        elapsed: float,
    ) -> None:
        try:
            library_version = version("ryan-tools")
        except PackageNotFoundError:
            library_version = None
        status = {130: "interrupted", 1: "failed"}.get(exit_code)
        if status is None:
            status = "preview" if dry_run else "exported" if details.outputs else "skipped"
        print(
            json.dumps(
                {
                    "workflow": self.source,
                    "wrapper_version": self.version,
                    "library_version": library_version,
                    "dry_run": dry_run,
                    "exit_code": exit_code,
                    "status": status,
                    "elapsed_seconds": round(elapsed, 3),
                    "config": effective,
                    "discovered": details.discovered if details.discovered is not None else details.progress.scheduled,
                    "completed": details.progress.completed,
                    "failed": details.progress.failed,
                    "succeeded": details.progress.succeeded,
                    "skipped": details.progress.skipped,
                    "failed_inputs": [
                        {"path": str(path), "reason": reason} for path, reason in details.progress.failed_inputs[:20]
                    ],
                    "outputs": [str(path) for path in details.outputs],
                    "error": error,
                }
            )
        )


def _resolve_settings(
    settings: CombinationSettings, original_directory: Path
) -> tuple[Path, Path | None, _WorkflowArguments]:
    working = _absolute_path(settings.working_directory, original_directory, setting="WORKING_DIR")
    roots = [_absolute_path(path, working, setting="PATHS_TO_PROCESS") for path in settings.paths_to_process]
    output = (
        _absolute_path(settings.output_directory, working, setting="OUTPUT_DIR")
        if settings.output_directory is not None
        else None
    )
    logfile = _absolute_path(settings.log_file, working, setting="LOG_FILE") if settings.log_file is not None else None
    validate_dashboard_settings(refresh_per_second=settings.live_refresh_per_second, max_rows=settings.live_max_rows)
    if settings.export_mode not in ("excel", "parquet", "both"):
        msg = f"Invalid EXPORT_MODE {settings.export_mode!r}; use 'excel', 'parquet' or 'both'."
        raise ValueError(msg)
    console_level = settings.console_log_level
    if console_level is not None:
        console_level = normalize_log_level(console_level)
    if settings.json_summary and console_level is None:
        console_level = "WARNING"
    return (
        working,
        output,
        {
            "paths_to_process": roots,
            "include_data_types": list(settings.include_data_types),
            "locations_to_include": tuple(settings.locations_to_include) or None,
            "use_live_dashboard": settings.use_live_dashboard and not settings.json_summary and not settings.dry_run,
            "live_refresh_per_second": settings.live_refresh_per_second,
            "live_max_rows": settings.live_max_rows,
            "console_log_level": console_level,
            "log_file": str(logfile) if logfile is not None else None,
            "file_log_level": normalize_log_level(settings.file_log_level),
            "export_mode": settings.export_mode,
        },
    )


def _absolute_path(value: str | Path, base: Path, *, setting: str) -> Path:
    if isinstance(value, str) and not value.strip():
        msg = f"{setting} must be a non-blank path (e.g. 'results')."
        raise ValueError(msg)
    path = Path(value).expanduser()
    return (base / path).absolute()
