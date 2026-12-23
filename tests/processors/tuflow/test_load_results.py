"""Exercise strict loading and cache validation with synthetic native result files."""

from collections import Counter
from pathlib import Path

import pandas as pd
import pytest

from ryan_library import tuflow
from ryan_library.functions.tuflow._cache_policy import COLLECTION_CACHE_DIRECTORY, CacheMode, collection_cache_key
from ryan_library.processors.tuflow.base_processor import BaseProcessor
from ryan_library.processors.tuflow.parquet_bundle import processing_identity
from ryan_library.processors.tuflow.processor_collection import ProcessorCollection
from ryan_library.processors.tuflow.source_fingerprint import source_signature


def _source(base: Path, index: int, value: str = "10") -> Path:
    file = base / f"Run_01.0p_0060m_TP{index:02d}_1d_Q.csv"
    file.write_text(f"Index,Time,Q C1 [run],Q C2 [run]\n1,0,1,2\n2,1,{value},4\n", encoding="utf-8")
    return file


def _pomm_source(base: Path, index: int, *, valid_flows: bool = True) -> Path:
    run = f"Run_01.0p_0060m_TP{index:02d}"
    source = base / f"{run}_POMM.csv"
    rows: list[list[str | int]] = [
        [run, "Location", "U/S Structure Water Level"],
        [run, "Time", "Dry"],
        [run, "Maximum (Extracted from Time Series)", -99999],
        [run, "Time of Maximum", 1],
        [run, "Minimum (Extracted From Time Series)", -99999],
        [run, "Time of Minimum", 2],
    ]
    if valid_flows:
        for row, values in zip(
            rows, [("Flow", "Flow"), ("Zero", "Signed"), (0, -2), (1, 1), (0, -5), (2, 2)], strict=True
        ):
            row.extend(values)
    pd.DataFrame(rows).to_csv(source, header=False, index=False)
    return source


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


@pytest.mark.parametrize("mode", ["off", "auto", "readonly", "refresh"])
def test_strict_load_distinguishes_invalid_selection_from_skip(tmp_path: Path, mode: CacheMode) -> None:
    source = _pomm_source(tmp_path, 1)
    cache = tmp_path / "cache"
    if mode == "readonly":
        tuflow.load_results([tmp_path], ["POMM"], cache_directory=cache, cache_mode="auto")

    with pytest.raises(ValueError, match=rf"{source.name}.*INVALID.*no_data=2"):
        tuflow.load_results([tmp_path], ["POMM"], cache_directory=cache, cache_mode=mode, locations=["Dry"])

    missing = tuflow.load_results([tmp_path], ["POMM"], cache_directory=cache, cache_mode=mode, locations=["Absent"])
    assert missing.processors == []
    full = tuflow.load_results([tmp_path], ["POMM"], cache_directory=cache, cache_mode=mode)
    (processor,) = full.processors
    assert processor.input_health == "PARTIAL"
    assert processor.rejection_reasons == {"all_missing_extrema": 1, "no_data": 2}
    by_location = processor.df.set_index("Location")
    assert by_location.loc["Dry", "Max"] == -99999
    assert by_location["AbsMax"].isna().to_dict() == {"Dry": True, "Zero": False, "Signed": False}
    assert by_location.loc["Zero", "AbsMax"] == 0
    assert by_location.loc["Signed", "SignedAbsMax"] == -5


@pytest.mark.parametrize("mode", ["off", "auto", "refresh"])
def test_invalid_full_source_is_never_cached(tmp_path: Path, mode: CacheMode) -> None:
    source = _pomm_source(tmp_path, 1, valid_flows=False)
    cache = tmp_path / "cache"

    with pytest.raises(ValueError, match=rf"{source.name}.*INVALID.*all_missing_extrema=1.*no_data=2"):
        tuflow.load_results([tmp_path], ["POMM"], cache_directory=cache, cache_mode=mode)

    assert not cache.exists()


def test_strict_selection_rejects_source_present_po_location_with_no_rows(tmp_path: Path) -> None:
    source = tmp_path / "Run_01.0p_0060m_TP01_PO.csv"
    source.write_text("Dummy,Time,Q,Q\nDummy,Time,Dry,Wet\nrow,0,inf,1\nrow,1,inf,2\n", encoding="utf-8")
    cache = tmp_path / "cache"
    tuflow.load_results([tmp_path], ["PO"], cache_directory=cache, cache_mode="auto")

    with pytest.raises(ValueError, match=rf"{source.name}.*INVALID.*nonfinite=2"):
        tuflow.load_results([tmp_path], ["PO"], cache_directory=cache, cache_mode="readonly", locations=["Dry"])


@pytest.mark.parametrize("mode", ["readonly", "auto", "refresh"])
def test_existing_invalid_snapshot_remains_available_only_for_diagnostics(tmp_path: Path, mode: CacheMode) -> None:
    source = _pomm_source(tmp_path, 1, valid_flows=False)
    cache = tmp_path / "cache"
    target = cache / COLLECTION_CACHE_DIRECTORY / collection_cache_key(processing_identity(), source_signature(source))
    processor = BaseProcessor.from_file(source)
    processor.process()
    assert not processor.raw_df.empty
    collection = ProcessorCollection()
    collection.add_processor(processor)
    collection.to_parquet(target)
    manifest = target / "manifest.json"
    original = manifest.read_bytes()

    with pytest.raises(ValueError, match=rf"{source.name}.*INVALID.*no_data=2"):
        tuflow.load_results([tmp_path], ["POMM"], cache_directory=cache, cache_mode=mode)

    assert manifest.read_bytes() == original
    assert not (target / ".versions").exists()
    (restored,) = ProcessorCollection.from_parquet(target).processors
    assert restored.input_health == "INVALID"
    assert restored.df["AbsMax"].isna().all()


def test_each_load_checks_processing_files_twice_independent_of_source_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sources = [_pomm_source(tmp_path, index) for index in range(1, 11)]
    cache = tmp_path / "cache"
    package = Path(tuflow.__file__).parent
    reads: Counter[Path] = Counter()
    read_bytes = Path.read_bytes

    def record(path: Path) -> bytes:
        if path.is_relative_to(package):
            reads[path] += 1
        return read_bytes(path)

    monkeypatch.setattr(Path, "read_bytes", record)
    processing_identity()
    assert set(reads.values()) == {1}
    expected = reads + reads
    reads.clear()

    cold = tuflow.load_results([tmp_path], ["POMM"], cache_directory=cache, cache_mode="auto")
    assert len(cold.processors) == len(sources)
    assert reads == expected
    reads.clear()
    warm = tuflow.load_results([tmp_path], ["POMM"], cache_directory=cache, cache_mode="readonly")
    assert reads == expected
    for previous, restored in zip(cold.processors, warm.processors, strict=True):
        pd.testing.assert_frame_equal(previous.df, restored.df)


@pytest.mark.parametrize(
    ("filename", "reason"),
    [
        ("tuflow_results_validation_and_datatypes.json", "registry differs"),
        ("POMMProcessor.py", "processing semantics have changed"),
    ],
)
def test_package_byte_changes_invalidate_cache_between_calls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, filename: str, reason: str
) -> None:
    _pomm_source(tmp_path, 1)
    cache = tmp_path / "cache"
    fresh = tuflow.load_results([tmp_path], ["POMM"], cache_directory=cache, cache_mode="auto")
    (original,) = (cache / COLLECTION_CACHE_DIRECTORY).iterdir()
    read_bytes = Path.read_bytes

    def changed(path: Path) -> bytes:
        value = read_bytes(path)
        return value + b"\n" if path.name == filename else value

    monkeypatch.setattr(Path, "read_bytes", changed)
    with pytest.raises(ValueError, match="real directory"):
        tuflow.load_results([tmp_path], ["POMM"], cache_directory=cache, cache_mode="readonly")
    with pytest.raises(ValueError, match=reason):
        ProcessorCollection.from_parquet(original)
    updated = tuflow.load_results([tmp_path], ["POMM"], cache_directory=cache, cache_mode="auto")
    assert len(list((cache / COLLECTION_CACHE_DIRECTORY).iterdir())) == 2
    pd.testing.assert_frame_equal(fresh.processors[0].df, updated.processors[0].df)


def test_processing_change_during_readonly_load_stops_return(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _source(tmp_path, 1)
    cache = tmp_path / "cache"
    tuflow.load_results([tmp_path], ["Q"], cache_directory=cache, cache_mode="auto")
    registry_reads = 0
    read_bytes = Path.read_bytes

    def changed(path: Path) -> bytes:
        nonlocal registry_reads
        value = read_bytes(path)
        if path.name == "tuflow_results_validation_and_datatypes.json":
            registry_reads += 1
            if registry_reads > 1:
                return value + b"\n"
        return value

    monkeypatch.setattr(Path, "read_bytes", changed)
    with pytest.raises(ValueError, match="code or registry changed while loading"):
        tuflow.load_results([tmp_path], ["Q"], cache_directory=cache, cache_mode="readonly")
    assert registry_reads == 2
