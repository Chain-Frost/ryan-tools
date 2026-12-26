"""Inspect the cache directory before explicitly removing selected TUFLOW entries."""

from __future__ import annotations

import re
import shutil
import stat
from collections.abc import Collection
from contextlib import suppress
from dataclasses import dataclass, field, replace
from pathlib import Path
from tempfile import mkdtemp
from typing import Literal

from .functions.file_publication import publish_new_path
from .functions.file_verification import has_linked_component, is_junction
from .functions.tuflow._cache_policy import CACHE_KEY, COLLECTION_CACHE_DIRECTORY, collection_cache_key
from .functions.tuflow.po_measurement_cache import inspect_po_cache_identity
from .processors.tuflow.parquet_bundle import collection_cache_identity

_GENERATION = re.compile(r"[0-9a-f]{32}\Z")
_Stamp = tuple[str, int, int, int, int, int]


@dataclass(frozen=True, slots=True)
class TuflowCacheEntry:
    """One recognized entry, its disk size and source identity for cleanup preview."""

    path: Path
    kind: Literal["po_measurement", "result_collection"]
    size_bytes: int
    source_path: Path | None
    source_sha256: str | None
    measurement: str | None
    _stamp: tuple[_Stamp, ...] = field(repr=False)


def _ordinary(path: Path, *, directory: bool) -> bool:
    info = path.lstat()
    return (stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode)) and not is_junction(path)


def _collection_members(path: Path) -> tuple[Path, ...] | None:
    # Match the native one-processor snapshot layout, including complete older
    # generations. Extra files, publish locks and links make a bundle ineligible.
    children = {child.name for child in path.iterdir()}
    if children - {"manifest.json", "processors", ".versions"} or not {"manifest.json", "processors"} <= children:
        return None
    manifest = path / "manifest.json"
    if not _ordinary(manifest, directory=False):
        return None
    members = [path, manifest]
    generations = [path]
    if ".versions" in children:
        versions = path / ".versions"
        if not _ordinary(versions, directory=True):
            return None
        saved = sorted(versions.iterdir())
        if any(not _GENERATION.fullmatch(item.name) or not _ordinary(item, directory=True) for item in saved):
            return None
        members.extend([versions, *saved])
        generations.extend(saved)
    for generation in generations:
        processors = generation / "processors"
        if generation != path and {child.name for child in generation.iterdir()} != {"processors"}:
            return None
        if not _ordinary(processors, directory=True) or {child.name for child in processors.iterdir()} != {
            "000000.parquet"
        }:
            return None
        table = processors / "000000.parquet"
        if not _ordinary(table, directory=False):
            return None
        members.extend([processors, table])
    return tuple(members)


def _signature(path: Path, members: tuple[Path, ...]) -> tuple[int, tuple[_Stamp, ...]]:
    size = 0
    snapshots: list[_Stamp] = []
    for member in members:
        info = member.lstat()
        if stat.S_ISREG(info.st_mode):
            size += info.st_size
        snapshots.append(
            (str(member.relative_to(path)), info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_mode)
        )
    return size, tuple(snapshots)


def _describe(path: Path, kind: Literal["po_measurement", "result_collection"]) -> TuflowCacheEntry | None:
    try:
        if has_linked_component(path):
            return None
        if kind == "po_measurement":
            po = inspect_po_cache_identity(path)
            if po is None:
                return None
            source_sha256, measurement = po
            size, stamp = _signature(path, (path,))
            return TuflowCacheEntry(path, kind, size, None, source_sha256, measurement, stamp)
        if not CACHE_KEY.fullmatch(path.name) or not _ordinary(path, directory=True):
            return None
        members = _collection_members(path)
        native = collection_cache_identity(path) if members is not None else None
        if native is None or members is None:
            return None
        identity, source = native
        source_name = source.get("path")
        if not isinstance(source_name, str) or collection_cache_key(identity, source) != path.name:
            return None
        size, stamp = _signature(path, members)
        return TuflowCacheEntry(path, kind, size, Path(source_name), None, None, stamp)
    except (OSError, ValueError):
        return None


def inspect_tuflow_cache(cache_directory: str | Path) -> tuple[TuflowCacheEntry, ...]:
    """Preview recognized entries from a trusted cache root without writing.

    Native keys are recognized from the working directory that created them.
    Ownership inspection checks layout and identity metadata. Normal cache reads
    independently verify payload integrity and current source identity.
    """
    root = Path(cache_directory).expanduser().absolute()
    if has_linked_component(root):
        msg = f"Refusing a linked cache directory: {root}"
        raise ValueError(msg)
    if not root.exists():
        return ()
    candidates = [_describe(path, "po_measurement") for path in sorted(root.iterdir())]
    collections = root / COLLECTION_CACHE_DIRECTORY
    if not has_linked_component(collections) and collections.is_dir():
        candidates.extend(_describe(path, "result_collection") for path in sorted(collections.iterdir()))
    return tuple(entry for entry in candidates if entry is not None)


def _remove_entry(entry: TuflowCacheEntry) -> None:
    # Move to private staging and recheck before removal so replacement paths
    # or files added after preview cannot be deleted with the original entry.
    staging = Path(mkdtemp(prefix=".tuflow-cache-cleanup-", dir=entry.path.parent))
    staged = staging / entry.path.name
    try:
        publish_new_path(entry.path, staged)
        current = _describe(staged, entry.kind)
        if current is None or replace(current, path=entry.path) != entry:
            publish_new_path(staged, entry.path)
            msg = f"Cache entry changed after preview: {entry.path}"
            raise ValueError(msg)
        if entry.kind == "result_collection":
            shutil.rmtree(staged)
        else:
            staged.unlink()
    finally:
        # Preserve quarantined data if restoring a changed entry lost a race.
        with suppress(OSError):
            staging.rmdir()


def remove_tuflow_cache_entries(cache_directory: str | Path, entries: Collection[TuflowCacheEntry]) -> tuple[Path, ...]:
    """Remove explicitly selected preview entries after rechecking ownership and identity.

    Stop cache readers and writers before cleanup. Unrecognized layouts, linked
    paths and entries whose preview identity changed are excluded.
    """
    requested = tuple(dict.fromkeys(entries))
    current = set(inspect_tuflow_cache(cache_directory))
    if not set(requested) <= current:
        msg = "TUFLOW cache entries changed after preview or are outside the selected cache directory"
        raise ValueError(msg)
    for entry in requested:
        _remove_entry(entry)
    return tuple(entry.path for entry in requested)
