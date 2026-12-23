"""Opt-in, content-addressed Parquet storage for normalized PO measurements."""

import hashlib
import json
import os
import stat
from collections.abc import Callable
from dataclasses import dataclass
from itertools import pairwise
from math import isfinite
from pathlib import Path
from typing import Literal, cast

import pyarrow as pa
import pyarrow.parquet as pq

from ..file_publication import staged_new_output
from ..file_verification import has_linked_component
from ._cache_policy import CACHE_KEY, CacheMode, cache_key, validate_cache_mode
from .po_timeseries_checks import read_po_measurement

# Bump when storage, PO parsing or hydraulic sample normalization semantics change.
_CACHE_VERSION = 1
_IDENTITY = b"ryan.po.measurement"
_CHECKSUM = b"ryan.po.checksum"
_CACHE_ERRORS = (OSError, ValueError, TypeError, pa.ArrowException)
_Stamp = tuple[int, int, int, int, int]


@dataclass(frozen=True, slots=True)
class CachedMeasurement:
    """Measurement in source order and the outcome of the optional cache lookup."""

    hours: list[float]
    records: dict[str, list[float]]
    status: Literal["hit", "populated", "refreshed", "bypassed"]
    key: str | None
    source_sha256: str | None
    reason: str | None = None


class _SourceChangedError(OSError):
    """The selected source could not be kept stable for cache use."""


class _LinkedCacheDirectoryError(OSError):
    """A linked cache directory is outside the cache's publication contract."""


def _stamp(info: os.stat_result) -> _Stamp:
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _opened_stamp(descriptor: int, path_stamp: _Stamp) -> _Stamp:
    """Bind the open file to its path, keeping separate change times for subsequent checks."""
    handle_stamp = _stamp(os.fstat(descriptor))
    # Windows stat and fstat can give ctime different meanings for one file.
    # Compare identity, size and mtime across APIs. Compare all five fields
    # within each API before and after reading, as in the run progress reader.
    if handle_stamp[:4] != path_stamp[:4]:
        raise _SourceChangedError
    return handle_stamp


def _check_source(path: Path, stamp: _Stamp) -> None:
    try:
        if _stamp(path.stat()) == stamp:
            return
    except OSError:
        pass
    raise _SourceChangedError


def _fingerprint(path: Path) -> tuple[str, _Stamp]:
    stamp = _stamp(path.stat())
    with path.open("rb") as stream:
        opened = _opened_stamp(stream.fileno(), stamp)
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
        if _stamp(os.fstat(stream.fileno())) != opened:
            raise _SourceChangedError
    _check_source(path, stamp)
    return digest, stamp


def _clock_name(stations: list[str]) -> str:
    labels = {station.casefold() for station in stations}
    name = "__po_hours__"
    while name in labels:
        name += "_"
    return name


def _table_checksum(table: pa.Table, identity: bytes) -> bytes:
    digest = hashlib.sha256(identity)
    digest.update(json.dumps([table.num_rows, table.column_names]).encode("ascii"))
    for column in table.columns:
        for chunk in column.chunks:
            # Use little-endian IEEE 754 bytes independent of Parquet row groups.
            values = chunk.to_numpy(zero_copy_only=True).astype("<f8", copy=False)
            digest.update(values.tobytes())
    return digest.hexdigest().encode("ascii")


def _read_entry(entry: Path, identity: bytes) -> tuple[list[float], dict[str, list[float]]]:
    info = entry.lstat()
    if not stat.S_ISREG(info.st_mode) or has_linked_component(entry):
        msg = "Expected an ordinary cache file"
        raise ValueError(msg)
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    with os.fdopen(os.open(entry, flags), "rb") as stream:
        stamp = _stamp(info)
        try:
            opened = _opened_stamp(stream.fileno(), stamp)
        except _SourceChangedError as exc:
            msg = "Cache file changed before it was opened"
            raise ValueError(msg) from exc
        with pq.ParquetFile(stream, page_checksum_verification=True, arrow_extensions_enabled=False) as parquet:
            schema = parquet.schema_arrow
            metadata = schema.metadata or {}
            stations = schema.names[1:]
            if (
                set(metadata) != {_IDENTITY, _CHECKSUM}
                or metadata[_IDENTITY] != identity
                or not stations
                or schema.names[0] != _clock_name(stations)
                or any(not label or label != label.strip() for label in stations)
                or len({label.casefold() for label in stations}) != len(stations)
                or any(field.type != pa.float64() or field.metadata for field in schema)
            ):
                msg = "Invalid PO cache identity or schema"
                raise ValueError(msg)
            table = parquet.read()
        if _stamp(os.fstat(stream.fileno())) != opened or _stamp(entry.lstat()) != stamp or has_linked_component(entry):
            msg = "Cache file changed during reading"
            raise ValueError(msg)
    if not table.num_rows or any(column.null_count for column in table.columns):
        msg = "Invalid PO cache rows"
        raise ValueError(msg)
    if metadata[_CHECKSUM] != _table_checksum(table, identity):
        msg = "PO cache checksum differs"
        raise ValueError(msg)
    hours = cast(list[float], table.column(0).to_pylist())
    if not all(isfinite(value) for value in hours) or any(right <= left for left, right in pairwise(hours)):
        msg = "Invalid PO cache time axis"
        raise ValueError(msg)
    return hours, {label: cast(list[float], table.column(label).to_pylist()) for label in stations}


def _make_table(identity: bytes, hours: list[float], records: dict[str, list[float]]) -> pa.Table:
    names = [_clock_name(list(records)), *records]
    columns = [pa.array(values, type=pa.float64(), from_pandas=False) for values in (hours, *records.values())]
    table = pa.Table.from_arrays(columns, names=names)
    return table.replace_schema_metadata({_IDENTITY: identity, _CHECKSUM: _table_checksum(table, identity)})


def _check_cache_dir(cache_dir: Path) -> None:
    if has_linked_component(cache_dir):
        raise _LinkedCacheDirectoryError


def _publish_entry(entry: Path, table: pa.Table, check_source: Callable[[], None]) -> None:
    _check_cache_dir(entry.parent)
    entry.parent.mkdir(parents=True, exist_ok=True)
    _check_cache_dir(entry.parent)
    with staged_new_output(entry) as stage:
        with pq.ParquetWriter(stage, table.schema, use_dictionary=False, write_page_checksum=True) as writer:
            writer.write_table(table)
        check_source()
        _check_cache_dir(entry.parent)


def _populate_entry(
    path: Path,
    measurement: str,
    fingerprint: tuple[str, _Stamp],
    entry: Path,
    identity: bytes,
    *,
    refresh: bool = False,
) -> CachedMeasurement:
    hours, records = read_po_measurement(path, measurement)
    source_sha256, stamp = fingerprint
    status: Literal["hit", "populated", "refreshed", "bypassed"] = "populated"
    reason = None
    try:
        if _fingerprint(path) != fingerprint:
            raise _SourceChangedError
        _check_cache_dir(entry.parent)
        if refresh and os.path.lexists(entry):
            raise FileExistsError(entry)
        _publish_entry(entry, _make_table(identity, hours, records), lambda: _check_source(path, stamp))
    except FileExistsError:
        try:
            saved_hours, saved_records = _read_entry(entry, identity)
            if refresh:
                # The verified destination is immutable and describes this exact input.
                status = "refreshed"
            else:
                hours, records = saved_hours, saved_records
                status = "hit"
        except _CACHE_ERRORS:
            status, reason = "bypassed", "invalid_cache_entry"
    except _SourceChangedError:
        return CachedMeasurement(*read_po_measurement(path, measurement), "bypassed", None, None, "source_changed")
    except _LinkedCacheDirectoryError:
        status, reason = "bypassed", "linked_cache_directory"
    except _CACHE_ERRORS:
        status, reason = "bypassed", "cache_publish_failed"
    try:
        _check_source(path, stamp)
    except _SourceChangedError:
        return CachedMeasurement(*read_po_measurement(path, measurement), "bypassed", None, None, "source_changed")
    return CachedMeasurement(hours, records, status, entry.stem, source_sha256, reason)


def inspect_po_cache_identity(entry: Path) -> tuple[str, str] | None:
    """Check metadata ownership by matching the declared identity to the filename."""
    if entry.suffix != ".parquet" or not CACHE_KEY.fullmatch(entry.stem) or has_linked_component(entry):
        return None
    try:
        if not stat.S_ISREG(entry.lstat().st_mode):
            return None
        with pq.ParquetFile(entry, arrow_extensions_enabled=False) as parquet:
            metadata = parquet.schema_arrow.metadata or {}
        if set(metadata) != {_IDENTITY, _CHECKSUM}:
            return None
        identity = metadata[_IDENTITY]
        if not CACHE_KEY.fullmatch(metadata[_CHECKSUM].decode("ascii")) or cache_key(identity) != entry.stem:
            return None
        fields: object = json.loads(identity)
        if not isinstance(fields, list):
            return None
        values = cast("list[object]", fields)
        if len(values) != 3:
            return None
        version, source, measurement = values
        if type(version) is not int or version < 1 or not isinstance(source, str) or not CACHE_KEY.fullmatch(source):
            return None
        if not isinstance(measurement, str) or not measurement or measurement.strip().casefold() != measurement:
            return None
        return source, measurement
    except _CACHE_ERRORS:
        return None


def read_cached_po_measurement(
    path: Path, measurement: str, *, cache_dir: Path, cache_mode: CacheMode = "auto"
) -> CachedMeasurement:
    """Use a verified cache entry where available and parse CSV otherwise.

    The source is always fingerprinted by content. A missing entry can be published
    atomically. Existing paths, including corrupt entries, are left intact.
    Read-only mode requires a verified hit. Refresh always parses current source data.
    """
    validate_cache_mode(cache_mode)
    if cache_mode == "off":
        return CachedMeasurement(*read_po_measurement(path, measurement), "bypassed", None, None, "cache_disabled")
    try:
        source_sha256, stamp = _fingerprint(path)
    except OSError as exc:
        if cache_mode == "readonly":
            msg = f"Cannot verify the PO source for read-only cache use: {path}"
            raise ValueError(msg) from exc
        reason = "source_changed" if isinstance(exc, _SourceChangedError) else "source_unavailable"
        return CachedMeasurement(*read_po_measurement(path, measurement), "bypassed", None, None, reason)

    identity = json.dumps([_CACHE_VERSION, source_sha256, measurement.strip().casefold()]).encode("ascii")
    key = cache_key(identity)
    cache_dir = cache_dir.expanduser().absolute()
    entry = cache_dir / f"{key}.parquet"

    if cache_mode == "refresh":
        return _populate_entry(path, measurement, (source_sha256, stamp), entry, identity, refresh=True)
    try:
        _check_cache_dir(cache_dir)
        hours, records = _read_entry(entry, identity)
        _check_source(path, stamp)
        return CachedMeasurement(hours, records, "hit", key, source_sha256)
    except _CACHE_ERRORS as exc:
        if cache_mode == "readonly":
            msg = f"Cannot verify the read-only PO cache entry: {entry}"
            raise ValueError(msg) from exc
        if isinstance(exc, _SourceChangedError):
            return CachedMeasurement(*read_po_measurement(path, measurement), "bypassed", None, None, "source_changed")
        if isinstance(exc, FileNotFoundError):
            return _populate_entry(path, measurement, (source_sha256, stamp), entry, identity)
        reason = "linked_cache_directory" if isinstance(exc, _LinkedCacheDirectoryError) else "invalid_cache_entry"
        return CachedMeasurement(*read_po_measurement(path, measurement), "bypassed", key, source_sha256, reason)
