"""Combine multiple folders into a size-limited ZIP archive using 7-Zip.

Each input folder is stored as a top-level folder in the archive, including
when the source folders have different parent directories or drives. Existing
archives are never overwritten, and input folders are not modified. 7-Zip is
required; the script can discover standard Windows installations automatically.
Outputs larger than 5 GiB are split into ``.zip.001``, ``.zip.002``, and so on
so that every file is suitable for online upload. Completed parts are published
without replacement; a split set is not filesystem-atomic. After a crash,
inspect the .writing claim, staged directory and final parts before retrying.
Do not delete unverified files. Requires the installed ryan-tools package.

Example:
    python archive_compress_multiple_folders.py `
        -i "C:\\Data\\Run 1" "D:\\Results\\Run 2" -o "Q:\\Archives\\selected-runs.zip"

Alternatively, paste paths into DEFAULT_INPUT_PATHS and DEFAULT_OUTPUT_PATH
below, then run the script without command-line arguments.
"""

from __future__ import annotations

from pathlib import Path

SCRIPT_VERSION = "2026-12-02.1"

# ---------------------------------------------------------------------------
# Editable settings (command-line arguments override these values)
# ---------------------------------------------------------------------------
MAX_ARCHIVE_PART_SIZE_GIB = 5
MAX_ARCHIVE_PART_SIZE_BYTES = MAX_ARCHIVE_PART_SIZE_GIB * 1024**3
DEFAULT_INPUT_PATHS: list[Path] = [Path(r"C:\Data\Run 1"), Path(r"D:\Results\Run 2")]
DEFAULT_OUTPUT_PATH = Path(r"C:\Archives\selected-runs.zip")
DEFAULT_7ZIP_EXE: Path | None = None  # None = auto-discover 7z.exe
DEFAULT_EXCLUDED_FOLDERS: list[str] = []
DEFAULT_EXCLUDED_EXTENSIONS: list[str] = []
DEFAULT_DRY_RUN = False
DEFAULT_SHOW_PROGRESS = True
# ---------------------------------------------------------------------------

import argparse
import subprocess
import sys
import time
from collections.abc import Sequence

from ryan_library.functions.archive_utils import create_7zip_archive, find_7zip


def _normalise_extension(extension: str) -> str:
    return extension if extension.startswith(".") else f".{extension}"


def _seven_zip_version(executable: Path) -> str:
    try:
        result = subprocess.run(  # noqa: S603 - Probe the selected 7-Zip executable without passing archive paths.
            [str(executable)],
            capture_output=True,
            text=True,
            check=False,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return "unknown"
    for line in result.stdout.splitlines():
        if "7-Zip" in line:
            return line.strip()
    return "unknown"


def _format_file_size(size_bytes: int) -> str:
    """Return a concise binary file size for console reporting."""
    if size_bytes >= 1024**3:
        return f"{size_bytes / 1024**3:.2f} GiB"
    if size_bytes >= 1024**2:
        return f"{size_bytes / 1024**2:.1f} MiB"
    if size_bytes >= 1024:
        return f"{size_bytes / 1024:.1f} KiB"
    return f"{size_bytes} bytes"


def create_zip_from_folders(
    *,
    folders: Sequence[Path],
    output_archive: Path,
    executable: Path,
    excluded_folders: Sequence[str] = (),
    excluded_extensions: Sequence[str] = (),
    show_progress: bool = True,
) -> list[Path]:
    """Create a ZIP volume set containing each supplied folder at the archive root."""
    folders, output_archive = _validated_paths(folders, output_archive)
    exclusions = [f"-xr!{folder}" for folder in excluded_folders]
    exclusions.extend(f"-xr!*{_normalise_extension(extension)}" for extension in excluded_extensions)
    print("Scanning and compressing with 7-Zip...", flush=True)
    return list(
        create_7zip_archive(
            executable=executable,
            output_archive=output_archive,
            inputs=folders,
            exclusions=exclusions,
            max_part_size_bytes=MAX_ARCHIVE_PART_SIZE_BYTES,
            show_progress=show_progress,
        )
    )


def _validate_folder_names(folders: Sequence[Path]) -> None:
    """Reject duplicate archive-root folder names before compression."""
    folded_names = [folder.name.casefold() for folder in folders]
    duplicate_names = sorted(name for name in set(folded_names) if folded_names.count(name) > 1)
    if duplicate_names:
        names = ", ".join(duplicate_names)
        msg = f"Input folders must have unique top-level names; duplicate name(s): {names}"
        raise ValueError(msg)


def _validated_output_path(output_path: Path) -> Path:
    """Validate archive naming and reject existing destinations or volumes."""
    output_archive = output_path.absolute()
    if not output_archive.suffix:
        output_archive = output_archive.with_suffix(".zip")
    elif output_archive.suffix.casefold() != ".zip":
        msg = f"Output archive must use the .zip extension: {output_archive}"
        raise ValueError(msg)
    if not output_archive.parent.is_dir():
        msg = f"Output directory does not exist: {output_archive.parent}"
        raise ValueError(msg)
    base = output_archive.name.casefold()
    prefix = f"{base}."
    for candidate in output_archive.parent.iterdir():
        name = candidate.name.casefold()
        if name == base or (name.startswith(prefix) and name[len(prefix) :].isdigit()):
            msg = f"Output archive already exists: {candidate}"
            raise FileExistsError(msg)

    return output_archive


def _validated_paths(input_paths: Sequence[Path], output_path: Path) -> tuple[list[Path], Path]:
    folders: list[Path] = []
    for supplied_path in input_paths:
        folder = supplied_path.absolute()
        if not folder.is_dir():
            msg = f"Input folder does not exist or is not a directory: {folder}"
            raise ValueError(msg)
        # Compare physical identity to collapse junctions, symlinks and mapped/UNC aliases.
        if any(folder.samefile(previous) for previous in folders):
            continue
        folders.append(folder)

    if not folders:
        msg = "At least one input folder is required."
        raise ValueError(msg)

    _validate_folder_names(folders)

    output_archive = _validated_output_path(output_path)

    # Physical containment is intentional here: following links prevents the
    # temporary archive from being created inside a source via a junction/symlink.
    physical_output = output_archive.resolve(strict=False)
    for folder in folders:
        if physical_output.is_relative_to(folder.resolve(strict=True)) or any(
            parent.samefile(folder) for parent in (output_archive.parent, *output_archive.parent.parents)
        ):
            msg = f"Output archive must not be inside an input folder: {folder}"
            raise ValueError(msg)
    return folders, output_archive


def _print_request(
    folders: Sequence[Path],
    output_archive: Path,
    executable: Path | None,
    configured_excluded_folders: Sequence[str],
    configured_excluded_extensions: Sequence[str],
) -> None:
    """Show configured inputs and executable details before processing."""
    print(f"Script: {Path(__file__).name} {SCRIPT_VERSION}")
    print(f"Python: {sys.version.split()[0]}")
    if executable is not None and executable.is_file():
        print(f"7-Zip: {_seven_zip_version(executable)} ({executable})")
    else:
        print("7-Zip: not currently available (required for a real run)")
    print(f"Output: {output_archive}")
    print(f"Maximum file size: {MAX_ARCHIVE_PART_SIZE_GIB} GiB")
    print("Folders:")
    for folder in folders:
        print(f"  - {folder}")
    if configured_excluded_folders:
        print(f"Excluded folder names: {', '.join(configured_excluded_folders)}")
    if configured_excluded_extensions:
        print(f"Excluded extensions: {', '.join(map(_normalise_extension, configured_excluded_extensions))}")


def main(
    *,
    input_paths: Sequence[Path],
    output_path: Path,
    seven_zip_exe: Path | None = None,
    force_auto_discovery: bool = False,
    excluded_folders: Sequence[str] | None = None,
    excluded_extensions: Sequence[str] | None = None,
    dry_run: bool | None = None,
    show_progress: bool | None = None,
) -> int:
    """Validate the request and combine the selected folders into one ZIP."""
    try:
        folders, output_archive = _validated_paths(input_paths, output_path)
        configured_exe = (
            None if force_auto_discovery else seven_zip_exe if seven_zip_exe is not None else DEFAULT_7ZIP_EXE
        )
        executable = configured_exe.absolute() if configured_exe is not None else find_7zip()
        configured_excluded_folders = tuple(
            excluded_folders if excluded_folders is not None else DEFAULT_EXCLUDED_FOLDERS
        )
        configured_excluded_extensions = tuple(
            excluded_extensions if excluded_extensions is not None else DEFAULT_EXCLUDED_EXTENSIONS
        )
        configured_dry_run = dry_run if dry_run is not None else DEFAULT_DRY_RUN
        configured_show_progress = show_progress if show_progress is not None else DEFAULT_SHOW_PROGRESS
        if (executable is None or not executable.is_file()) and not configured_dry_run:
            location = executable if executable is not None else "auto-discovery"
            msg = f"7-Zip executable not found ({location}). Use --seven-zip-exe."
            raise ValueError(msg)

        _print_request(folders, output_archive, executable, configured_excluded_folders, configured_excluded_extensions)
        if configured_dry_run:
            print("Dry run complete; no archive was created.")
            return 0

        if executable is None:
            msg = "7-Zip executable is required for a real run."
            raise ValueError(msg)

        started_at = time.monotonic()
        created_archives = create_zip_from_folders(
            folders=folders,
            output_archive=output_archive,
            executable=executable,
            excluded_folders=configured_excluded_folders,
            excluded_extensions=configured_excluded_extensions,
            show_progress=configured_show_progress,
        )
        elapsed_seconds = time.monotonic() - started_at
    except (FileExistsError, OSError, RuntimeError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if len(created_archives) == 1:
        archive_size = _format_file_size(created_archives[0].stat().st_size)
        print(f"Created ZIP archive: {created_archives[0]} ({archive_size})")
    else:
        print(f"Created {len(created_archives)} ZIP archive parts:")
        for created_archive in created_archives:
            print(f"  - {created_archive} ({_format_file_size(created_archive.stat().st_size)})")
    print(f"Elapsed time: {elapsed_seconds / 60:.1f} minutes")
    return 0


def _parse_cli_arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "-i",
        "--input-paths",
        type=Path,
        nargs="+",
        default=None,
        help="Folders to add to the ZIP; overrides DEFAULT_INPUT_PATHS.",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=None,
        help="Output ZIP path; overrides DEFAULT_OUTPUT_PATH. The .zip extension is added when omitted.",
    )
    executable_group = parser.add_mutually_exclusive_group()
    executable_group.add_argument(
        "--seven-zip-exe",
        type=Path,
        default=None,
        help="Explicit 7z executable path; otherwise automatically discovered.",
    )
    executable_group.add_argument(
        "--auto-seven-zip",
        action="store_true",
        help="Force automatic 7-Zip discovery, overriding an edited DEFAULT_7ZIP_EXE.",
    )
    parser.add_argument(
        "--exclude-folders",
        "--exclude-folder",
        action="extend",
        nargs="*",
        default=None,
        help="Folder names to exclude recursively; repeat the option or supply no names to clear edited defaults.",
    )
    parser.add_argument(
        "--exclude-extensions",
        "--exclude-extension",
        action="extend",
        nargs="*",
        default=None,
        help="Extensions to exclude recursively; repeat the option or supply no values to clear edited defaults.",
    )
    parser.add_argument(
        "--dry-run",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Validate and show the plan without creating a ZIP.",
    )
    parser.add_argument(
        "--progress",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Show or hide live 7-Zip and publication progress.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {SCRIPT_VERSION}")
    return parser.parse_args(argv)


if __name__ == "__main__":
    arguments = _parse_cli_arguments()
    raise SystemExit(
        main(
            input_paths=arguments.input_paths if arguments.input_paths is not None else DEFAULT_INPUT_PATHS,
            output_path=arguments.output if arguments.output is not None else DEFAULT_OUTPUT_PATH,
            seven_zip_exe=arguments.seven_zip_exe,
            force_auto_discovery=arguments.auto_seven_zip,
            excluded_folders=arguments.exclude_folders,
            excluded_extensions=arguments.exclude_extensions,
            dry_run=arguments.dry_run,
            show_progress=arguments.progress,
        )
    )
