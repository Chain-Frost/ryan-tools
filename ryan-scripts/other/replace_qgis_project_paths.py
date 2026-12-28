r"""Preview or batch-repair absolute drive references in Windows QGS/QGZ projects.

Use the installed ryan-tools package. Run the script from an allowed location
and pass --working-directory to select another folder. The process keeps its
working directory. Repair changes recognised layer sources and creates new
project copies only when --write is enabled. Close projects in QGIS before
writing copies.

Examples:
  python replace_qgis_project_paths.py --working-directory "P:\Project\GIS" --no-pause
  python replace_qgis_project_paths.py --project "P:\Project\GIS\Model.qgz" --write --no-pause
"""

from __future__ import annotations

from pathlib import Path

SCRIPT_VERSION = "2026-12-29.1"
WORKING_DIR = Path()
# Empty selects every project in WORKING_DIR. Relative selections use that folder.
PROJECTS: list[Path] = []
RECURSIVE = False
OLD_DRIVE = "Q:"
NEW_DRIVE = "W:"
OUTPUT_SUFFIX = "_repathed"
WRITE = False
PAUSE_ON_FINISH = True

import argparse
import re
import sys
from xml.etree import ElementTree as ET
from zipfile import BadZipFile, LargeZipFile

from ryan_spatial.functions.qgis_project import plan_source_path_changes, write_project_path_changes

from ryan_library.functions.wrapper_utils import pause_console, print_wrapper_banner


def _drive_roots(old_drive: str, new_drive: str) -> tuple[Path, Path]:
    if not all(re.fullmatch(r"[A-Za-z]:", drive) for drive in (old_drive, new_drive)):
        message = "OLD_DRIVE / NEW_DRIVE must be drive prefixes such as Q: and W:"
        raise ValueError(message)
    if old_drive.upper() == new_drive.upper():
        message = "OLD_DRIVE and NEW_DRIVE must differ"
        raise ValueError(message)
    # The slash makes Q:/ a drive root rather than Q:'s current directory.
    old_root, new_root = Path(f"{old_drive.upper()}/"), Path(f"{new_drive.upper()}/")
    if not old_root.is_absolute():
        message = "Drive-prefix repair requires Windows Python"
        raise ValueError(message)
    return old_root, new_root


def _select_projects(directory: Path, selected: list[Path], *, recursive: bool, suffix: str) -> list[Path]:
    if not directory.is_dir():
        message = f"Working directory does not exist: {directory}"
        raise ValueError(message)
    if selected:
        projects = list(dict.fromkeys((directory / path).absolute() for path in selected))
    else:
        candidates = directory.rglob("*") if recursive else directory.iterdir()
        projects = sorted(
            path
            for path in candidates
            if path.suffix.lower() in {".qgs", ".qgz"}
            and path.is_file()
            and not path.stem.casefold().endswith(suffix.casefold())
        )
    if not projects:
        message = f"No QGS/QGZ projects selected in {directory}"
        raise ValueError(message)
    for project in projects:
        if project.suffix.lower() not in {".qgs", ".qgz"} or not project.is_file():
            message = f"Not an existing QGS/QGZ file: {project}"
            raise ValueError(message)
    return projects


def _explicit_source(uri: str) -> bool:
    # The shared planner resolves relative paths first. Batch drive repair
    # applies only to source URIs that explicitly name a filesystem location.
    path = uri.partition("|")[0].strip()
    if path.lower().startswith("file:"):
        location = path[5:]
        return location.startswith("/") or Path(location).is_absolute()
    return Path(path).is_absolute()


def _process(project: Path, *, roots: tuple[Path, Path], suffix: str, write: bool) -> bool:
    output = project.with_name(f"{project.stem}{suffix}{project.suffix}")
    if output.exists() or output.is_symlink():
        message = f"Output already exists: {output}"
        raise FileExistsError(message)
    changes = [
        change
        for change in plan_source_path_changes(project, replace_root=roots, relative=False, output_project_path=output)
        if _explicit_source(change.old_uri)
    ]
    print(f"{project}: {len(changes)} source replacements" + (f" -> {output}" if changes else ""))
    if write and changes:
        write_project_path_changes(project, output, changes)
        print(f"Wrote {output}")
    return bool(changes)


def _banner() -> None:
    print_wrapper_banner(
        wrapper_file=Path(__file__),
        wrapper_version=SCRIPT_VERSION,
        wrapper_source="other/replace_qgis_project_paths.py",
    )


def _run_batch(directory: Path, args: argparse.Namespace) -> int:
    suffix: str = args.output_suffix
    if not suffix or any(char in suffix for char in '<>:"/\\|?*'):
        message = "OUTPUT_SUFFIX must be a nonempty filename suffix such as _repathed"
        raise ValueError(message)
    roots = _drive_roots(args.old_drive, args.new_drive)
    selected: list[Path] = PROJECTS if args.project is None else args.project
    projects = _select_projects(directory, selected, recursive=args.recursive, suffix=suffix)
    failures = 0
    changed = 0
    for project in projects:
        try:
            changed += _process(project, roots=roots, suffix=suffix, write=args.write)
        except (OSError, ValueError, BadZipFile, LargeZipFile, ET.ParseError) as error:
            print(f"ERROR {project}: {error}", file=sys.stderr)
            failures += 1
    print(
        f"Checked {len(projects)} projects; {changed} with source replacements; {failures} failures. "
        + ("Write enabled." if args.write else "Preview only; use --write to create copies.")
    )
    return 1 if failures else 0


def main(argv: list[str] | None = None) -> int:
    """Select QGIS projects, preview their source changes and optionally write copies."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--version", action="version", version=SCRIPT_VERSION)
    parser.add_argument("--working-directory", type=Path, default=WORKING_DIR)
    parser.add_argument("--project", nargs="+", action="extend", type=Path, default=None)
    parser.add_argument("--recursive", action=argparse.BooleanOptionalAction, default=RECURSIVE)
    parser.add_argument("--old-drive", default=OLD_DRIVE)
    parser.add_argument("--new-drive", default=NEW_DRIVE)
    parser.add_argument("--output-suffix", default=OUTPUT_SUFFIX)
    parser.add_argument("--write", action=argparse.BooleanOptionalAction, default=WRITE)
    parser.add_argument("--pause", action=argparse.BooleanOptionalAction, default=PAUSE_ON_FINISH)
    args = parser.parse_args(argv)
    _banner()
    try:
        result = _run_batch(args.working_directory.absolute(), args)
    except (OSError, ValueError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        result = 1
    _banner()
    if args.pause:
        pause_console()
    return result


if __name__ == "__main__":
    raise SystemExit(main())
