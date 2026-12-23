"""Use real native Q inputs to exercise cache reuse, invalidation and strict failures."""

from pathlib import Path

import pandas as pd
import pytest

from ryan_library import tuflow
from ryan_library.processors.tuflow.base_processor import BaseProcessor


def _source(base: Path, index: int, value: str = "10") -> Path:
    file = base / f"Run_01.0p_0060m_TP{index:02d}_1d_Q.csv"
    file.write_text(f"Index,Time,Q C1 [run],Q C2 [run]\n1,0,1,2\n2,1,{value},4\n", encoding="utf-8")
    return file


def test_reuse_and_refresh(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    source = _source(tmp_path, 1)
    cache = tmp_path / "cache"
    baseline = tuflow.load_results([tmp_path], ["Q"], cache_directory=cache)
    assert not cache.exists()
    with pytest.raises(ValueError, match="real directory"):
        tuflow.load_results([tmp_path], ["Q"], cache_directory=cache, cache_mode="readonly")
    assert not cache.exists()
    calls: list[Path] = []
    process = tuflow.process_file

    def record(path: Path) -> BaseProcessor | None:
        calls.append(path)
        return process(path)

    monkeypatch.setattr(tuflow, "process_file", record)
    tuflow.load_results([tmp_path], ["Q"], cache_directory=cache, cache_mode="auto", locations=["C1"])
    hit = tuflow.load_results([tmp_path], ["Q"], cache_directory=cache, cache_mode="readonly")
    pd.testing.assert_frame_equal(hit.processors[0].df, baseline.processors[0].df)
    assert calls == [source]
    other = _source(tmp_path, 2)
    tuflow.load_results([tmp_path], ["Q"], cache_directory=cache, cache_mode="auto")
    assert calls == [source, other]
    _source(tmp_path, 1, "1234")
    other.unlink()
    fresh = tuflow.load_results([tmp_path], ["Q"], cache_directory=cache, cache_mode="auto")
    assert calls == [source, other, source]
    assert len(fresh.processors) == 1
    tuflow.load_results([tmp_path], ["Q"], cache_directory=cache, cache_mode="refresh")
    assert calls == [source, other, source, source]


def test_corruption_is_not_a_cache_miss(tmp_path: Path) -> None:
    _source(tmp_path, 1)
    cache = tmp_path / "cache"
    tuflow.load_results([tmp_path], ["Q"], cache_directory=cache, cache_mode="auto")
    member = next(cache.rglob("*.parquet"))
    member.write_bytes(b"damaged")
    with pytest.raises(ValueError):
        tuflow.load_results([tmp_path], ["Q"], cache_directory=cache, cache_mode="auto")
    assert member.read_bytes() == b"damaged"
