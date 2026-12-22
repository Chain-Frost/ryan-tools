"""Publish a closed raster set with rollback on synchronous rename failures."""

from __future__ import annotations

import time
from contextlib import ExitStack
from pathlib import Path
from uuid import uuid4

from ..file_publication import publish_new_path
from ..file_verification import is_junction

_SUFFIXES = (".msk", ".msk.aux.xml", ".aux.xml", ".ovr")


def cleanup_temporary_raster(path: Path) -> None:
    """Remove staged pixels and GDAL companions, including stem-based projections."""
    with ExitStack() as cleanup:
        for file in (path, path.with_suffix(".prj"), *(Path(str(path) + s) for s in _SUFFIXES)):
            cleanup.callback(file.unlink, missing_ok=True)


def _move(source: Path, target: Path) -> None:
    # Allow brief Windows indexer locks, including during recovery.
    for attempt in range(5):
        try:
            publish_new_path(source, target)
            return
        except PermissionError:
            if attempt == 4:
                raise
            time.sleep(0.5)


def _regular(path: Path) -> bool:
    if path.is_symlink() or is_junction(path):
        msg = f"Refusing linked raster product path: {path}"
        raise FileExistsError(msg)
    if path.is_dir():
        msg = (
            f"Raster sidecar path is a directory: {path}"
            if path.name.endswith(_SUFFIXES)
            else f"Raster output path is a directory: {path}"
        )
        raise IsADirectoryError(msg)
    if path.exists() and not path.is_file():
        msg = f"Refusing non-file raster product path: {path}"
        raise FileExistsError(msg)
    return path.is_file()


def _projection(stage: Path, target: Path) -> tuple[Path, Path] | None:
    staged = stage.with_suffix(".prj")
    projection = target.with_suffix(".prj")
    if _regular(projection):
        # Ownership is ambiguous. Reuse an identical projection in place only.
        if target.is_file() and staged.is_file() and projection.read_bytes() == staged.read_bytes():
            return None
        msg = f"Conflicting projection: {projection}"
        raise FileExistsError(msg)
    if _regular(target.with_suffix(".PRJ")):
        msg = f"Conflicting uppercase projection for {target}"
        raise FileExistsError(msg)
    if not staged.is_file():
        return None
    for suffix in (".shp", ".SHP", ".flt", ".FLT", ".asc", ".ASC"):
        sibling = target.with_suffix(suffix)
        if sibling != target and _regular(sibling):
            msg = f"Projection would also affect {sibling}"
            raise FileExistsError(msg)
    return staged, projection


def publish_rasters(
    rasters: list[tuple[Path, Path]],
    *,
    ascii_grid: bool,
    legend: tuple[Path, Path] | None = None,
) -> None:
    """Replace one product generation. Readers and other writers must be excluded by the caller.

    Undo moves in reverse order on failure. A failed restore retains its .old file.
    Backup cleanup occurs after commit and cannot initiate a partial rollback.
    """
    moves: list[tuple[Path, Path]] = []
    existing: list[Path] = []
    reserved: set[Path] = set()

    def reserve(path: Path, *, replace: bool = True) -> None:
        present = _regular(path)
        key = path.resolve()
        if key in reserved:
            msg = f"Raster product paths overlap: {path}"
            raise ValueError(msg)
        reserved.add(key)
        if present and replace:
            existing.append(path)

    for stage, target in rasters:
        reserve(target)
        moves.append((stage, target))
        for suffix in _SUFFIXES:
            old = Path(str(target) + suffix)
            new = Path(str(stage) + suffix)
            reserve(old)
            if new.is_file():
                moves.append((new, old))
        if ascii_grid:
            reserve(target.with_suffix(".prj"), replace=False)
            projection = _projection(stage, target)
            if projection:
                moves.append(projection)
    if legend:
        reserve(legend[1])
        moves.append(legend)

    _commit(existing, moves)


def _commit(existing: list[Path], moves: list[tuple[Path, Path]]) -> None:
    backups: list[Path] = []
    with ExitStack() as rollback:
        for previous in existing:
            backup = previous.with_name(f".{previous.name}.{uuid4().hex}.old")
            _move(previous, backup)
            rollback.callback(_move, backup, previous)
            backups.append(backup)
        for source, destination in moves:
            _move(source, destination)
            rollback.callback(_move, destination, source)
        rollback.pop_all()
    with ExitStack() as cleanup:
        for backup in backups:
            cleanup.callback(backup.unlink)
