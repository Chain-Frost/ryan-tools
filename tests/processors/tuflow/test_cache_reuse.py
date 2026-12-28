"""Exercise shared-root policies, wave projection and explicit cleanup."""

import os
from math import isnan
from pathlib import Path

import pandas as pd
import pytest

from ryan_library import tuflow_cache
from ryan_library.functions.tuflow.flood_wave import load_po_wave_measurement, review_loaded_po_wave
from ryan_library.tuflow import load_results
from ryan_library.tuflow_cache import inspect_tuflow_cache, remove_tuflow_cache_entries

PO = """,Time,H,Flow,Flow
,Time,A,A,B
,0,-99999,-2,1
,1,4,2,-2
,2,5,0,3
,3,-1,-1,2
"""


@pytest.fixture
def source(tmp_path: Path) -> Path:
    path = tmp_path / "Run_01p_00060m_TP01_PO.csv"
    path.write_text(PO, encoding="utf-8")
    return path


def test_one_root_preserves_distinct_cache_contracts(source: Path, tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    with pytest.raises(ValueError, match="read-only PO cache"):
        load_po_wave_measurement(source, "Flow", cache_dir=cache, cache_mode="readonly")
    assert not cache.exists()
    wave = load_po_wave_measurement(source, "Flow", cache_dir=cache)
    assert wave.cache
    assert wave.cache["status"] == "populated"
    native = load_results([source.parent], ["PO"], cache_mode="auto", cache_directory=cache)
    case_hit = load_po_wave_measurement(source, " floW ", cache_dir=cache, cache_mode="readonly")
    assert case_hit.cache
    assert case_hit.cache["status"] == "hit"
    assert case_hit.cache["key"] == wave.cache["key"]
    assert case_hit.records["A"] == (-2.0, 2.0, 0.0, -1.0)
    level = load_po_wave_measurement(source, "h", cache_dir=cache)
    assert isnan(level.records["A"][0])
    assert level.records["A"][-1] == -1.0
    old = source.stat()
    source.write_text(PO.replace("-2,1", "-3,1"), encoding="utf-8")
    os.utime(source, ns=(old.st_atime_ns, old.st_mtime_ns))
    assert source.stat().st_size == old.st_size
    assert source.stat().st_mtime_ns == old.st_mtime_ns
    with pytest.raises(ValueError, match="read-only PO cache"):
        load_po_wave_measurement(source, "Flow", cache_dir=cache, cache_mode="readonly")
    edited = load_po_wave_measurement(source, "Flow", cache_dir=cache, cache_mode="auto")
    assert edited.records["A"][0] == -3
    assert edited.cache
    assert edited.cache["source_sha256"] != wave.cache["source_sha256"]
    rewritten = load_po_wave_measurement(source, "Flow", cache_dir=cache, cache_mode="refresh")
    assert rewritten.cache
    assert rewritten.cache["status"] == "refreshed"
    stale = load_results([source.parent], ["PO"], cache_mode="readonly", cache_directory=cache)
    pd.testing.assert_frame_equal(native.processors[0].df, stale.processors[0].df)
    updated = load_results([source.parent], ["PO"], cache_mode="refresh", cache_directory=cache)
    assert not updated.processors[0].df.equals(native.processors[0].df)


def test_wave_selection_and_reuse_without_accessing_the_source(source: Path, tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    selected = load_po_wave_measurement(source, "FLOW", locations=[" B ", "A"], start_h=1.0, end_h=2.0)
    load_po_wave_measurement(source, "Flow", cache_dir=cache)
    hit = load_po_wave_measurement(
        source, "Flow", cache_dir=cache, cache_mode="readonly", locations=[" B ", "A"], start_h=1.0, end_h=2.0
    )
    assert selected.hours == hit.hours == (1, 2)
    assert list(selected.records) == ["A", "B"]
    assert selected.records == hit.records == {"A": (2, 0), "B": (-2, 3)}
    source.unlink()
    first = review_loaded_po_wave(selected, threshold=1, max_gap_h=1, rate_limit=10, reference="A")
    second = review_loaded_po_wave(selected, threshold=3, max_gap_h=1, rate_limit=10, reference="A")
    assert first.stations[0].wave
    assert first.stations[0].wave.final_fall_h == 1.5
    assert second.stations[0].wave
    assert second.stations[0].wave.final_fall_h is None


@pytest.mark.parametrize(
    ("contents", "message"),
    [
        (PO.replace("Time,A,A,B", "Time,A,A,a"), "duplicate PO location"),
        (PO.replace(",3,-1,-1,2", ",2,-1,-1,2"), "INVALID_TIME_AXIS"),
        (PO.replace(",3,-1,-1,2", ",3,-1,-1"), "MALFORMED_ROW"),
    ],
)
def test_projection_checks_full_headers_widths_and_time(source: Path, contents: str, message: str) -> None:
    source.write_text(contents, encoding="utf-8")
    with pytest.raises(ValueError, match=message):
        load_po_wave_measurement(source, "Flow", locations=["A"], start_h=0, end_h=1)


def test_explicit_cleanup_revalidates_and_preserves_other_files(source: Path, tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    load_results([source.parent], ["PO"], cache_mode="auto", cache_directory=cache)
    load_results([source.parent], ["PO"], cache_mode="refresh", cache_directory=cache)
    load_po_wave_measurement(source, "Flow", cache_dir=cache)
    native, wave = sorted(inspect_tuflow_cache(cache), key=lambda entry: entry.kind, reverse=True)
    stray = cache / ("e" * 64 + ".parquet")
    stray.write_bytes(b"unrelated")
    unknown = native.path / "notes.txt"
    unknown.write_text("keep", encoding="utf-8")
    with pytest.raises(ValueError, match="changed after preview"):
        remove_tuflow_cache_entries(cache, [native, wave])
    assert wave.path.exists()
    assert unknown.read_text(encoding="utf-8") == "keep"
    unknown.unlink()
    preview = inspect_tuflow_cache(cache)
    assert {entry.path for entry in preview} == {native.path, wave.path}
    assert set(remove_tuflow_cache_entries(cache, preview)) == {native.path, wave.path}
    assert not native.path.exists()
    assert not wave.path.exists()
    assert stray.read_bytes() == b"unrelated"
    assert source.read_text(encoding="utf-8") == PO


def test_cleanup_rolls_back_when_a_new_file_appears_after_preflight(
    source: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache = tmp_path / "cache"
    load_results([source.parent], ["PO"], cache_mode="auto", cache_directory=cache)
    (entry,) = inspect_tuflow_cache(cache)
    publish = tuflow_cache.publish_new_path

    def add_file_before_move(old: Path, new: Path) -> None:
        if old == entry.path:
            (old / "concurrent.txt").write_text("keep", encoding="utf-8")
        publish(old, new)

    monkeypatch.setattr(tuflow_cache, "publish_new_path", add_file_before_move)
    with pytest.raises(ValueError, match="changed after preview"):
        remove_tuflow_cache_entries(cache, [entry])
    assert (entry.path / "concurrent.txt").read_text(encoding="utf-8") == "keep"


def test_cleanup_preserves_both_paths_when_rollback_name_is_claimed(
    source: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache = tmp_path / "cache"
    load_results([source.parent], ["PO"], cache_mode="auto", cache_directory=cache)
    (entry,) = inspect_tuflow_cache(cache)
    publish = tuflow_cache.publish_new_path

    def claim_original_path(old: Path, new: Path) -> None:
        if old == entry.path:
            (old / "concurrent.txt").write_text("moved", encoding="utf-8")
            publish(old, new)
            old.mkdir()
            (old / "replacement.txt").write_text("new", encoding="utf-8")
        else:
            publish(old, new)

    monkeypatch.setattr(tuflow_cache, "publish_new_path", claim_original_path)
    with pytest.raises(FileExistsError):
        remove_tuflow_cache_entries(cache, [entry])
    assert (entry.path / "replacement.txt").read_text(encoding="utf-8") == "new"
    (quarantined,) = entry.path.parent.glob(".tuflow-cache-cleanup-*/*/concurrent.txt")
    assert quarantined.read_text(encoding="utf-8") == "moved"


def test_both_readonly_modes_leave_corrupt_payloads_untouched(source: Path, tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    load_results([source.parent], ["PO"], cache_mode="auto", cache_directory=cache)
    load_po_wave_measurement(source, "Flow", cache_dir=cache)
    native, wave = sorted(inspect_tuflow_cache(cache), key=lambda entry: entry.kind, reverse=True)
    member = next(native.path.rglob("*.parquet"))
    for path in (wave.path, member):
        path.write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="read-only PO cache"):
        load_po_wave_measurement(source, "Flow", cache_dir=cache, cache_mode="readonly")
    with pytest.raises(ValueError):
        load_results([source.parent], ["PO"], cache_mode="readonly", cache_directory=cache)
    fallback = load_po_wave_measurement(source, "Flow", cache_dir=cache)
    assert fallback.cache
    assert fallback.cache["reason"] == "invalid_cache_entry"
    assert wave.path.read_bytes() == member.read_bytes() == b"corrupt"
