"""Content identity and failure-safe publication for the PO measurement cache."""

import hashlib
import os
from concurrent.futures import ThreadPoolExecutor
from math import copysign, isnan
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace
from typing import cast

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ryan_library.functions.tuflow import po_measurement_cache as cache
from ryan_library.functions.tuflow.po_timeseries_checks import read_po_measurement

PO = (
    "Run,Location,Flow,Flow,Flow,H\n"
    'file,Time,"Z, first",__po_hours__,../A,Other\n'
    ",0,-2.5,7,0,4\n"
    ",1.25,-0.0,,-1,5\n"
    ",2.5,4.5,9,1,6\n"
)


@pytest.fixture
def source(tmp_path: Path) -> Path:
    path = tmp_path / "model_PO.csv"
    path.write_text(PO, encoding="utf-8")
    return path


def test_hit_preserves_the_csv_series(source: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    folder = tmp_path / "cache"
    hours, records = read_po_measurement(source, "Flow")
    first = cache.read_cached_po_measurement(source, "Flow", cache_dir=folder)
    assert first.status == "populated"
    assert first.source_sha256 == hashlib.sha256(source.read_bytes()).hexdigest()
    (entry,) = folder.iterdir()
    assert entry.name == f"{first.key}.parquet"
    with pq.ParquetFile(entry) as parquet:
        assert parquet.schema_arrow.names == ["__po_hours___", "Z, first", "__po_hours__", "../A"]

    def unexpected_read(_path: Path, _measurement: str) -> tuple[list[float], dict[str, list[float]]]:
        pytest.fail("A verified cache hit should not parse CSV")

    monkeypatch.setattr(cache, "read_po_measurement", unexpected_read)
    second = cache.read_cached_po_measurement(source, " FLOw ", cache_dir=folder)
    assert second.status == "hit"
    assert second.key == first.key
    assert second.source_sha256 == first.source_sha256
    assert second.hours == hours
    assert list(second.records) == list(records)
    assert second.records["Z, first"] == records["Z, first"]
    assert copysign(1, second.records["Z, first"][1]) == copysign(1, records["Z, first"][1])
    assert isnan(second.records["__po_hours__"][1])
    assert second.records["../A"] == records["../A"]


def test_source_contents_measurement_and_version_each_change_identity(
    source: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "cache"
    baseline = cache.read_cached_po_measurement(source, "Flow", cache_dir=folder)
    another = cache.read_cached_po_measurement(source, "H", cache_dir=folder)
    assert another.source_sha256 == baseline.source_sha256
    assert another.key != baseline.key
    assert another.records == {"Other": [4, 5, 6]}
    stat = source.stat()
    source.write_text(PO.replace("-2.5", "-3.5"), encoding="utf-8")
    os.utime(source, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert source.stat().st_size == stat.st_size
    assert source.stat().st_mtime_ns == stat.st_mtime_ns
    edited = cache.read_cached_po_measurement(source, "Flow", cache_dir=folder)
    assert edited.status == "populated"
    assert edited.source_sha256 != baseline.source_sha256
    assert edited.records["Z, first"][0] == -3.5
    monkeypatch.setattr(cache, "_CACHE_VERSION", 1000)
    upgraded = cache.read_cached_po_measurement(source, "Flow", cache_dir=folder)
    assert upgraded.status == "populated"
    assert upgraded.source_sha256 == edited.source_sha256
    assert len({baseline.key, another.key, edited.key, upgraded.key}) == 4
    assert len(list(folder.iterdir())) == 4


@pytest.mark.parametrize("valid_parquet", [True, False])
def test_corrupt_entry_is_bypassed_and_preserved(source: Path, tmp_path: Path, *, valid_parquet: bool) -> None:
    folder = tmp_path / "cache"
    cached = cache.read_cached_po_measurement(source, "Flow", cache_dir=folder)
    (entry,) = folder.iterdir()
    if valid_parquet:
        with pq.ParquetFile(entry) as parquet:
            table = parquet.read()
        modified = table.set_column(1, table.schema.field(1), pa.array([-5.0, -0.0, 4.5]))
        with pq.ParquetWriter(entry, modified.schema) as writer:
            writer.write_table(modified)
    else:
        entry.write_bytes(b"corrupt")
    damaged = entry.read_bytes()
    result = cache.read_cached_po_measurement(source, "Flow", cache_dir=folder)
    assert result.status == "bypassed"
    assert result.reason == "invalid_cache_entry"
    assert result.key == cached.key
    assert result.records["Z, first"][0] == -2.5
    assert entry.read_bytes() == damaged


def test_concurrent_publication_reuses_the_winner(
    source: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "cache"
    barrier = Barrier(2, timeout=10)

    def synchronized_read(path: Path, measurement: str) -> tuple[list[float], dict[str, list[float]]]:
        result = read_po_measurement(path, measurement)
        barrier.wait()
        return result

    monkeypatch.setattr(cache, "read_po_measurement", synchronized_read)
    with ThreadPoolExecutor(max_workers=2) as workers:
        futures = [workers.submit(cache.read_cached_po_measurement, source, "Flow", cache_dir=folder) for _ in range(2)]
        receipts = [future.result(timeout=15) for future in futures]
    assert {receipt.status for receipt in receipts} == {"populated", "hit"}
    assert receipts[0].key == receipts[1].key
    (entry,) = folder.iterdir()
    assert entry.name == f"{receipts[0].key}.parquet"


def test_source_changes_during_parsing_are_not_cached(
    source: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "cache"

    def racing_read(path: Path, measurement: str) -> tuple[list[float], dict[str, list[float]]]:
        result = read_po_measurement(path, measurement)
        path.write_text(PO.replace("-2.5", "-3.5"), encoding="utf-8")
        return result

    monkeypatch.setattr(cache, "read_po_measurement", racing_read)
    result = cache.read_cached_po_measurement(source, "Flow", cache_dir=folder)
    assert result.status == "bypassed"
    assert result.reason == "source_changed"
    assert result.records["Z, first"][0] == -3.5
    assert not folder.exists()


def test_linked_cache_entry_is_never_followed_or_replaced(source: Path, tmp_path: Path) -> None:
    folder = tmp_path / "cache"
    cache.read_cached_po_measurement(source, "Flow", cache_dir=folder)
    (entry,) = folder.iterdir()
    elsewhere = tmp_path / "moved.parquet"
    entry.rename(elsewhere)
    original = elsewhere.read_bytes()
    try:
        entry.symlink_to(elsewhere)
    except OSError as exc:
        pytest.skip(f"File symlinks unavailable: {exc}")
    result = cache.read_cached_po_measurement(source, "Flow", cache_dir=folder)
    assert result.status == "bypassed"
    assert result.reason == "invalid_cache_entry"
    assert entry.is_symlink()
    assert elsewhere.read_bytes() == original


def test_invalid_source_does_not_create_a_cache(source: Path, tmp_path: Path) -> None:
    folder = tmp_path / "cache"
    with pytest.raises(ValueError, match="No PO locations"):
        cache.read_cached_po_measurement(source, "Missing", cache_dir=folder)
    assert not folder.exists()


def _independent_load(source: Path, folder: Path) -> tuple[int, str, str | None]:
    import time

    ready = folder.parent / f"ready-{os.getpid()}"
    ready.touch(exist_ok=False)
    deadline = time.monotonic() + 30
    while len(list(folder.parent.glob("ready-*"))) < 2:
        if time.monotonic() >= deadline:
            msg = "Second independent cache writer did not start"
            raise TimeoutError(msg)
        time.sleep(0.05)
    result = cache.read_cached_po_measurement(source, "Flow", cache_dir=folder)
    return os.getpid(), result.status, result.key


def test_independent_processes_publish_one_measurement(source: Path, tmp_path: Path) -> None:
    """Use the Windows spawn model on both platforms and verify from a third process."""
    import multiprocessing
    from concurrent.futures import ProcessPoolExecutor

    folder = tmp_path / "shared"
    with ProcessPoolExecutor(max_workers=2, mp_context=multiprocessing.get_context("spawn")) as workers:
        futures = [workers.submit(_independent_load, source, folder) for _ in range(2)]
        outcomes = [future.result(timeout=90) for future in futures]
    assert len({pid for pid, _, _ in outcomes}) == 2
    assert sorted(status for _, status, _ in outcomes) == ["hit", "populated"]
    verified = cache.read_cached_po_measurement(source, "Flow", cache_dir=folder, cache_mode="readonly")
    assert {key for _, _, key in outcomes} == {verified.key}
    assert verified.records["Z, first"][0] == -2.5
    assert list(folder.iterdir()) == [folder / f"{verified.key}.parquet"]
    assert source.read_text(encoding="utf-8") == PO


@pytest.mark.parametrize("change", ["different_ctime", "replaced", "changed_during_read"])
@pytest.mark.parametrize("target", ["csv", "parquet"])
def test_path_and_handle_observations(
    source: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, target: str, change: str
) -> None:
    """Different timestamp origins are harmless. Identity and within-handle changes still matter."""
    folder = tmp_path / "cache"
    assert cache.read_cached_po_measurement(source, "Flow", cache_dir=folder).status == "populated"
    (entry,) = folder.iterdir()
    identity = (entry if target == "parquet" else source).stat()
    original = os.fstat
    calls = 0

    def handle_metadata(fd: int) -> os.stat_result:
        nonlocal calls
        value = original(fd)
        if not os.path.samestat(value, identity):
            return value
        calls += 1
        return cast(
            os.stat_result,
            SimpleNamespace(
                st_dev=value.st_dev,
                st_ino=value.st_ino + int(change == "replaced"),
                st_size=value.st_size,
                st_mtime_ns=value.st_mtime_ns,
                st_ctime_ns=value.st_ctime_ns + 1_000_000_000 + (calls if change == "changed_during_read" else 0),
            ),
        )

    monkeypatch.setattr(os, "fstat", handle_metadata)
    if change == "different_ctime":
        hit = cache.read_cached_po_measurement(source, "Flow", cache_dir=folder, cache_mode="readonly")
        assert hit.status == "hit"
        assert hit.records["Z, first"][0] == -2.5
        assert calls >= 2
    else:
        with pytest.raises(ValueError, match="Cannot verify"):
            cache.read_cached_po_measurement(source, "Flow", cache_dir=folder, cache_mode="readonly")
        bypass = cache.read_cached_po_measurement(source, "Flow", cache_dir=folder)
        assert bypass.reason == ("source_changed" if target == "csv" else "invalid_cache_entry")
        assert bypass.records["Z, first"][0] == -2.5
