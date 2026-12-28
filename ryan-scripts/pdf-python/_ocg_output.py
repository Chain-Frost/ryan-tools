"""Output safeguards shared by the repository-only OCG utilities."""

from __future__ import annotations

import os
import stat
from pathlib import Path
from tempfile import TemporaryDirectory

from pypdf import PdfWriter


def _path_key(path: Path) -> str:
    # Reject ambiguous batches even when preflight runs on a case-sensitive host.
    return os.path.normpath(path.absolute()).casefold()


def _check_destination(destination: Path) -> None:
    absolute = destination.absolute()
    for component in (absolute, *absolute.parents):
        if component.name not in {"", ".."} and (component.name.endswith((" ", ".")) or ":" in component.name):
            msg = f"Output contains an ambiguous Windows path component: {destination}"
            raise ValueError(msg)
        try:
            info = component.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(info.st_mode) or (os.name == "nt" and info.st_reparse_tag == stat.IO_REPARSE_TAG_MOUNT_POINT):
            msg = f"Refusing linked output path: {component}"
            raise ValueError(msg)
        if component == absolute:
            msg = f"Output already exists: {destination}"
            raise FileExistsError(msg)
        if not stat.S_ISDIR(info.st_mode):
            msg = f"Output parent is not a directory: {component}"
            raise NotADirectoryError(msg)


def preflight_outputs(plan: list[tuple[Path, Path]]) -> None:
    """Check every source and destination before creating any output."""
    source_keys: set[str] = set()
    for source, _ in plan:
        if not source.is_file():
            msg = f"Input is not an existing file: {source}"
            raise FileNotFoundError(msg)
        # Compare the supplied path and its physical target to catch source aliases.
        source_keys.update((_path_key(source), _path_key(source.resolve(strict=True))))

    destination_keys: set[str] = set()
    destination_parent_keys: set[str] = set()
    for _, destination in plan:
        key = _path_key(destination)
        normalized = Path(os.path.normpath(destination.absolute()))
        parent_keys = {_path_key(parent) for parent in normalized.parents}
        if key in source_keys:
            msg = f"Refusing output that aliases an input PDF: {destination}"
            raise ValueError(msg)
        if key in destination_keys:
            msg = f"Duplicate output destination: {destination}"
            raise ValueError(msg)
        if key in destination_parent_keys or parent_keys & destination_keys:
            msg = f"Output destinations overlap: {destination}"
            raise ValueError(msg)
        _check_destination(destination)
        destination_keys.add(key)
        destination_parent_keys.update(parent_keys)


def publish_pdf(writer: PdfWriter, destination: Path, *, create_parents: bool = False) -> None:
    """Publish a closed, staged PDF using the platform's no-clobber operation."""
    _check_destination(destination)
    if create_parents:
        destination.parent.mkdir(parents=True, exist_ok=True)
    _check_destination(destination)
    with TemporaryDirectory(prefix=".ocg-", dir=destination.parent) as workspace:
        staged = Path(workspace) / "output.pdf"
        with staged.open("xb") as handle:
            writer.write(handle)
        _check_destination(destination)
        if os.name == "nt":
            # Windows rename refuses an existing target. POSIX rename replaces it.
            staged.rename(destination)
        else:
            os.link(staged, destination)
