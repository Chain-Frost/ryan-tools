"""Audit raster counterpart presence and freshness, not numerical equivalence.

For FLT rasters require <stem>.hdr and consider optional <stem>.flt.aux.xml.
Standalone .prj files are not raster freshness dependencies. Match names
case-insensitively and report missing, ambiguous, unusable and stale members.
No pixel, CRS, NoData or georeferencing comparison is performed.

Requires the installed ryan-tools package. Example:
    python check_flt_tif.py -i "D:\\Results" --preview --no-pause

Relative report paths are based on the first input directory. The default
creates a new report; --overwrite explicitly permits replacing an existing
regular report. --preview/--no-write creates no files.
"""

# moved from unsorted, not tested in production yet - 2026-08-20

from __future__ import annotations

from pathlib import Path

WRAPPER_VERSION = "2026-12-03.1"
DEFAULT_INPUT_DIR = Path()
DEFAULT_OUTPUT_FILE = Path("missing_tifs.txt")
DEFAULT_PRIMARY_EXT = ".flt"
DEFAULT_SECONDARY_EXT = ".tif"
WRITE = True
OVERWRITE = False
PAUSE_ON_FINISH = True
CONSOLE_LOG_LEVEL = "SUCCESS"

import argparse
import ctypes
import os
import stat
from concurrent.futures import ThreadPoolExecutor
from tempfile import TemporaryDirectory

from loguru import logger

from ryan_library.functions.file_verification import has_linked_component, is_junction
from ryan_library.functions.loguru_helpers import setup_logger
from ryan_library.functions.path_stuff import PathLike, PathOrList, to_path_list
from ryan_library.functions.wrapper_utils import pause_console, print_wrapper_banner


def _walk_error(error: OSError) -> None:
    raise error


def parallel_walk(directory: Path) -> list[Path]:
    """Enumerate directories without following symlinks or junctions."""
    all_paths: list[Path] = []
    for root, dirs, _files in os.walk(directory, onerror=_walk_error):
        folder = Path(root)
        kept: list[str] = []
        for name in sorted(dirs):
            child = folder / name
            if child.is_symlink() or is_junction(child):
                logger.warning("Skipping linked directory {}", child)
            else:
                kept.append(name)
        dirs[:] = kept
        all_paths.append(folder)
    return all_paths


def _find_member(
    index: dict[str, list[Path]],
    expected: Path,
    primary: Path,
    kind: str,
    findings: list[str],
    *,
    required: bool,
) -> Path | None:
    candidates = index.get(expected.name.casefold(), [])
    if not candidates:
        if required:
            findings.append(f"MISSING_{kind}\t{primary}\t{expected}")
        return None
    if len(candidates) != 1:
        paths = ", ".join(str(path) for path in candidates)
        findings.append(f"AMBIGUOUS_{kind}\t{primary}\t{paths}")
        return None
    member = candidates[0]
    if member.is_symlink() or is_junction(member) or not member.is_file():
        findings.append(f"UNUSABLE_{kind}\t{primary}\t{member}")
        return None
    return member


def _audit_primary(index: dict[str, list[Path]], primary: Path, primary_ext: str, secondary_ext: str) -> list[str]:
    findings: list[str] = []
    valid_primary = _find_member(index, primary, primary, "PRIMARY", findings, required=True)
    if valid_primary is None:
        return findings
    secondary = _find_member(index, primary.with_suffix(secondary_ext), primary, "SECONDARY", findings, required=True)
    dependencies = [valid_primary]
    if primary_ext.casefold() == ".flt":
        header = _find_member(index, primary.with_suffix(".hdr"), primary, "HEADER", findings, required=True)
        auxiliary = _find_member(
            index,
            primary.with_name(primary.name + ".aux.xml"),
            primary,
            "AUXILIARY",
            findings,
            required=False,
        )
        dependencies.extend(path for path in (header, auxiliary) if path is not None)
    if secondary is not None:
        secondary_mtime = secondary.stat().st_mtime_ns
        for dependency in dependencies:
            if dependency.stat().st_mtime_ns > secondary_mtime:
                findings.append(f"STALE_SECONDARY\t{primary}\t{dependency} newer than {secondary}")
    return findings


def check_files_in_directory(args: tuple[Path, str, str]) -> list[str]:
    """Report issues for each primary raster in one directory."""
    directory, primary_ext, secondary_ext = args
    index: dict[str, list[Path]] = {}
    for member in sorted(directory.iterdir()):
        index.setdefault(member.name.casefold(), []).append(member)
    findings: list[str] = []
    for name, members in sorted(index.items()):
        if name.endswith(primary_ext.casefold()):
            findings.extend(_audit_primary(index, members[0], primary_ext, secondary_ext))
    return findings


def _validate_extensions(primary: str, secondary: str) -> None:
    for extension in (primary, secondary):
        if not extension.startswith(".") or not extension[1:].isalnum():
            message = f"Expected a single file suffix: {extension!r}"
            raise ValueError(message)
    if primary.casefold() == secondary.casefold():
        message = "Primary and secondary extensions must differ"
        raise ValueError(message)


def _output_state(output: Path, *, overwrite: bool) -> tuple[int, int, int, int, int] | None:
    # Preserve mapped drive/UNC spelling, but reject linked destination components.
    if has_linked_component(output):
        message = f"Linked report destination is not supported: {output}"
        raise ValueError(message)
    name = output.name.casefold()
    protected = (
        DEFAULT_PRIMARY_EXT.casefold(),
        DEFAULT_SECONDARY_EXT.casefold(),
        ".flt",
        ".tif",
        ".tiff",
        ".hdr",
        ".aux.xml",
        ".prj",
        ".ovr",
        ".msk",
    )
    # Reject raster names even if absent, and Windows ADS/trailing-dot aliases.
    if name.endswith(protected) or name.endswith((".", " ")) or ":" in name:
        message = f"Report path may alias a raster or dependency: {output}"
        raise ValueError(message)
    if not os.path.lexists(output):
        return None
    if not overwrite:
        message = f"Report already exists: {output}; use --overwrite to replace it"
        raise FileExistsError(message)
    # SMB may report a link count of one for multiple names. DRIVE_FIXED
    # identifies local fixed storage, including when a drive letter is used.
    if os.name == "nt" and ctypes.windll.kernel32.GetDriveTypeW(output.anchor) != 3:
        message = f"Cannot verify hard links for overwrite on this drive; choose a new report path: {output}"
        raise ValueError(message)
    metadata = output.stat()
    if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1:
        message = f"Existing report must be a regular file without other hard links: {output}"
        raise ValueError(message)
    return metadata.st_dev, metadata.st_ino, metadata.st_size, metadata.st_mtime_ns, metadata.st_ctime_ns


def _publish_report(
    output: Path, findings: list[str], *, overwrite: bool, expected: tuple[int, int, int, int, int] | None
) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    if _output_state(output, overwrite=overwrite) != expected:
        message = f"Report destination changed during audit: {output}"
        raise FileExistsError(message)
    with TemporaryDirectory(prefix=".flt-audit-", dir=output.parent) as workspace:
        staged = Path(workspace) / "report.txt"
        with staged.open("w", encoding="utf-8", newline="\n") as stream:
            stream.write("Raster counterpart presence/freshness audit; not numerical equivalence.\n")
            stream.write("Standalone .prj files are excluded from freshness checking.\n")
            stream.write("STATUS\tPRIMARY\tDETAIL\n")
            stream.writelines(f"{line}\n" for line in findings)
        if _output_state(output, overwrite=overwrite) != expected:
            message = f"Report destination changed during audit: {output}"
            raise FileExistsError(message)
        if expected is not None:
            # Explicit overwrite only. The user must control the destination directory.
            staged.replace(output)
        elif os.name == "nt":
            # Windows rename is no-clobber, unlike POSIX rename.
            staged.rename(output)
        else:
            os.link(staged, output)


def main(
    *,
    input_directories: PathOrList | None = None,
    output_file: PathLike | None = None,
    write: bool | None = None,
    overwrite: bool | None = None,
) -> int:
    """Scan raster metadata and optionally publish a report."""
    try:
        targets = list(
            dict.fromkeys(
                path.expanduser().absolute()
                for path in to_path_list(DEFAULT_INPUT_DIR if input_directories is None else input_directories)
            )
        )
        if not targets or any(not target.is_dir() or has_linked_component(target) for target in targets):
            message = "Every input must be an existing unlinked directory"
            raise ValueError(message)
        _validate_extensions(DEFAULT_PRIMARY_EXT, DEFAULT_SECONDARY_EXT)
        effective_write = WRITE if write is None else write
        effective_overwrite = OVERWRITE if overwrite is None else overwrite
        if type(effective_write) is not bool or type(effective_overwrite) is not bool:
            message = "WRITE and OVERWRITE must be True or False"
            raise ValueError(message)
        output = Path(DEFAULT_OUTPUT_FILE if output_file is None else output_file).expanduser()
        output = (targets[0] / output).absolute()
        expected = _output_state(output, overwrite=effective_overwrite) if effective_write else None
        directories = list(dict.fromkeys(folder for root in targets for folder in parallel_walk(root)))
        logger.info("Scanning {} directories for raster dependencies", len(directories))
        with ThreadPoolExecutor() as executor:
            results = executor.map(
                check_files_in_directory,
                ((folder, DEFAULT_PRIMARY_EXT, DEFAULT_SECONDARY_EXT) for folder in directories),
            )
            findings = [finding for result in results for finding in result]
        if not effective_write:
            for finding in findings:
                logger.success("{}", finding)
            logger.success("Preview: {} findings; no report written", len(findings))
            return 0
        _publish_report(output, findings, overwrite=effective_overwrite, expected=expected)
        logger.success("Report written to {} with {} findings (presence/freshness only)", output, len(findings))
        return 0
    except (OSError, ValueError, TypeError):
        logger.exception("Raster counterpart audit failed")
        return 1


def _parse_cli_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("-i", "--input_directories", type=Path, nargs="+", help="Root directories to scan.")
    parser.add_argument("--output", "--output-file", type=Path, help="Report path; relative to first input root.")
    parser.add_argument("--write", action=argparse.BooleanOptionalAction, default=None)
    parser.add_argument("--preview", dest="write", action="store_false", default=None, help="Do not create a report.")
    parser.add_argument("--overwrite", action=argparse.BooleanOptionalAction, default=None)
    parser.add_argument("--pause", action=argparse.BooleanOptionalAction, default=None)
    parser.add_argument("--version", action="version", version=WRAPPER_VERSION)
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_cli_arguments()
    print_wrapper_banner(
        wrapper_source="gdal-python/check_flt_tif.py", wrapper_file=Path(__file__), wrapper_version=WRAPPER_VERSION
    )
    # Console only: an unchecked file-log path could modify a selected raster.
    with setup_logger(console_log_level=CONSOLE_LOG_LEVEL):
        result = main(
            input_directories=args.input_directories,
            output_file=args.output,
            write=args.write,
            overwrite=args.overwrite,
        )
    print_wrapper_banner(
        wrapper_source="gdal-python/check_flt_tif.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        leading_blank_line=True,
    )
    if PAUSE_ON_FINISH if args.pause is None else args.pause:
        pause_console()
    raise SystemExit(result)
