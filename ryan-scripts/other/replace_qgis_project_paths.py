r"""Replace a drive prefix throughout QGS/QGZ XML, creating separate project copies.

Run this script from an allowed location and pass --working-directory to select
another folder; the process never changes directory. No QGIS installation is
needed. All matching XML text is replaced (including labels/custom properties),
not just layer sources. Relative paths and binary QGD contents are unchanged.
QGS companion QGD files and all QGZ members are preserved in the new copy.
Close projects in QGIS before copying them. Existing outputs are never replaced.

Examples (preview by default; add --write to create copies):
  python replace_qgis_project_paths.py --working-directory "P:\Project\GIS" --no-pause
  python replace_qgis_project_paths.py --project "P:\Project\GIS\Model.qgz" --write --no-pause
  python replace_qgis_project_paths.py --working-directory "P:\Project\GIS" --project A.qgs B.qgz --write --no-pause
"""

from __future__ import annotations

from pathlib import Path

SCRIPT_VERSION = "2026-12-07.1"
WORKING_DIR = Path()
# Empty selects every QGS/QGZ directly in WORKING_DIR. Relative selections use it.
PROJECTS: list[Path] = []
RECURSIVE = False
OLD_DRIVE = "Q:"
NEW_DRIVE = "W:"
OUTPUT_SUFFIX = "_repathed"
# Deliberate opt-in creates NEW copies; originals and existing outputs are protected.
WRITE = False
PAUSE_ON_FINISH = True

import argparse
import re
import shutil
import sys
from contextlib import ExitStack
from xml.etree import ElementTree as ET
from zipfile import BadZipFile, ZipFile


def _banner() -> None:
    try:
        from ryan_library.functions.wrapper_utils import print_wrapper_banner

        print_wrapper_banner(
            wrapper_file=Path(__file__),
            wrapper_version=SCRIPT_VERSION,
            wrapper_source="other/replace_qgis_project_paths.py",
        )
    except (ImportError, OSError, TypeError):
        print(f"{Path(__file__).absolute()} | version {SCRIPT_VERSION}")


def _check_auxiliary(path: Path) -> None:
    for ending in ("-wal", "-shm", "-journal"):
        if path.with_name(path.name + ending).exists():
            message = f"Close QGIS/SQLite before copying auxiliary file: {path} ({ending} present)"
            raise ValueError(message)


def _replace(document: bytes, old: str, new: str) -> tuple[bytes, int]:
    # QGIS writes UTF-8. Reject other encodings rather than damaging their bytes.
    text = document.decode("utf-8-sig")
    root = ET.fromstring(document)  # noqa: S314 -- local, explicitly selected project XML
    if root.tag != "qgis":
        message = "Expected a QGIS project XML root"
        raise ValueError(message)
    # Include file:///Q:/ and URL-encoded colons/separators; retain slash style.
    # A boundary avoids replacing the tail of strings such as OTHERQ:/.
    pattern = re.compile(r"(?<![\w])" + re.escape(old[0]) + r"(?P<colon>:|%3a)(?=[/\\]|%2f|%5c)", re.IGNORECASE)
    changed, count = pattern.subn(lambda match: new[0] + match["colon"], text)
    result = changed.encode("utf-8")
    if document.startswith(b"\xef\xbb\xbf"):
        result = b"\xef\xbb\xbf" + result
    ET.fromstring(result)  # noqa: S314 -- validate before writing
    return result, count


def _process(project: Path, *, old: str, new: str, suffix: str, write: bool) -> int:
    output = project.with_name(project.stem + suffix + project.suffix)
    auxiliary = project.with_suffix(".qgd")
    new_auxiliary = output.with_suffix(".qgd")
    if output.exists() or output.is_symlink() or new_auxiliary.exists() or new_auxiliary.is_symlink():
        message = f"Output already exists: {output} or {new_auxiliary}"
        raise FileExistsError(message)
    _check_auxiliary(auxiliary)
    _check_auxiliary(new_auxiliary)
    with ExitStack() as stack:
        archive = stack.enter_context(ZipFile(project)) if project.suffix.lower() == ".qgz" else None
        member = None
        if archive is not None:
            members = [info for info in archive.infolist() if info.filename.lower().endswith(".qgs")]
            if len(members) != 1:
                message = f"Expected exactly one QGS member in {project}"
                raise ValueError(message)
            member = members[0]
            source = stack.enter_context(archive.open(member))
        else:
            source = stack.enter_context(project.open("rb"))
        document = source.read(64 * 1024 * 1024 + 1)
        if len(document) > 64 * 1024 * 1024:
            message = f"Project XML exceeds 64 MiB: {project}"
            raise ValueError(message)
        edited, count = _replace(document, old, new)
        print(f"{project}: {count} replacements" + (f" -> {output}" if count else ""))
        if not write or not count:
            return count
        # Exclusive creation also protects against destinations created after discovery.
        # Keep incomplete outputs on an I/O failure for inspection; never delete a raced path.
        with output.open("xb") as destination:
            if archive is None:
                destination.write(edited)
            else:
                with ZipFile(destination, "w") as target:
                    target.comment = archive.comment
                    for info in archive.infolist():
                        if info is member:
                            target.writestr(info, edited)
                        else:
                            with archive.open(info) as original, target.open(info, "w") as copied:
                                shutil.copyfileobj(original, copied)
        if auxiliary.exists():
            with auxiliary.open("rb") as original, new_auxiliary.open("xb") as copied:
                shutil.copyfileobj(original, copied)
            _check_auxiliary(auxiliary)
    print(f"Wrote {output}")
    return count


def main(argv: list[str] | None = None) -> int:  # noqa: C901 - Own selection, validation and per-project outcomes at the CLI boundary.
    """Select projects independently of script location and process each once."""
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
        directory = args.working_directory.absolute()
        if not directory.is_dir():
            message = f"Working directory does not exist: {directory}"
            raise ValueError(message)
        if not all(re.fullmatch(r"[A-Za-z]:", drive) for drive in (args.old_drive, args.new_drive)):
            message = "OLD_DRIVE / NEW_DRIVE must be drive prefixes such as Q: and W:"
            raise ValueError(message)
        if args.old_drive.upper() == args.new_drive.upper():
            message = "OLD_DRIVE and NEW_DRIVE must differ"
            raise ValueError(message)
        if not args.output_suffix or any(char in args.output_suffix for char in '<>:"/\\|?*'):
            message = "OUTPUT_SUFFIX must be a nonempty filename suffix such as _repathed"
            raise ValueError(message)
        selected: list[Path] = PROJECTS if args.project is None else args.project
        if selected:
            projects = [(directory / Path(path)).absolute() for path in selected]
        else:
            candidates = directory.rglob("*") if args.recursive else directory.iterdir()
            projects = sorted(
                path
                for path in candidates
                if path.suffix.lower() in {".qgs", ".qgz"} and not path.stem.endswith(args.output_suffix)
            )
        projects = list(dict.fromkeys(projects))
        if not projects:
            message = f"No QGS/QGZ projects selected in {directory}"
            raise ValueError(message)
        for project in projects:
            if project.suffix.lower() not in {".qgs", ".qgz"} or not project.is_file():
                message = f"Not an existing QGS/QGZ file: {project}"
                raise ValueError(message)
        failures = 0
        changed = 0
        for project in projects:
            try:
                changed += bool(
                    _process(
                        project, old=args.old_drive, new=args.new_drive, suffix=args.output_suffix, write=args.write
                    )
                )
            except (OSError, ValueError, BadZipFile, ET.ParseError) as error:
                print(f"ERROR {project}: {error}", file=sys.stderr)
                if args.write:
                    print(
                        "An incomplete output may remain after an I/O failure; inspect it before retrying.",
                        file=sys.stderr,
                    )
                failures += 1
        print(
            f"Checked {len(projects)} projects; {changed} with replacements; {failures} failures. "
            + ("Write enabled." if args.write else "Preview only; use --write to create copies.")
        )
        result = 1 if failures else 0
    except (OSError, ValueError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        result = 1
    _banner()
    if args.pause and sys.stdin.isatty() and sys.stdout.isatty():
        try:
            input("Press Enter to close...")
        except EOFError:
            pass
    return result


if __name__ == "__main__":
    raise SystemExit(main())
