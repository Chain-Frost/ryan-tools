"""File-count bounded PO publication and compact sampled-event parity."""

from collections.abc import Iterator
from pathlib import Path
from unittest.mock import patch
from weakref import ref

import pandas as pd
import pytest

from ryan_library.functions.tuflow.closure_durations_functions import calculate_threshold_durations, summarise_results
from ryan_library.functions.tuflow.tuflow_common import process_file
from ryan_library.orchestrators.tuflow.bounded_po import build_sampled_po_closure_tables, export_po_parquet
from ryan_library.processors.tuflow.base_processor import BaseProcessor
from ryan_library.processors.tuflow.parquet_bundle import write_processor_stream
from ryan_library.processors.tuflow.processor_collection import ProcessorCollection


@pytest.fixture
def po_files(tmp_path: Path) -> list[Path]:
    result: list[Path] = []
    for duration in (60, 120):
        for tp in (1, 2):
            path = tmp_path / f"Model_01p_{duration:05d}m_TP{tp:02d}_PO.csv"
            path.write_text(
                "Dummy,Time,Q,H,Q\nDummy,Time,A,A,B\n"
                f"row,0,0,10.25,1\nrow,1,{tp * duration / 60},11.25,0\nrow,2,-1,12.25,3\n",
                encoding="utf-8",
            )
            result.append(path)
    return result


def _process(path: Path, locations: set[str] | None = None) -> BaseProcessor:
    processor = process_file(path, entity_filters=locations)
    assert processor is not None
    assert processor.processed
    return processor


@pytest.mark.parametrize("locations", [None, {"A"}])
def test_partition_roundtrip_and_sampled_summary_parity(
    po_files: list[Path], tmp_path: Path, locations: set[str] | None
) -> None:
    destination = tmp_path / "export.parquetdir"
    assert export_po_parquet([tmp_path], destination, locations=locations) == len(po_files)
    restored = ProcessorCollection.from_parquet(destination)
    source = [_process(path, locations) for path in sorted(po_files)]
    assert len(list((destination / "processors").glob("*.parquet"))) == len(source)
    for actual, expected in zip(restored.processors, source, strict=True):
        pd.testing.assert_frame_equal(actual.df, expected.df)
        assert actual.source_at_processing == expected.source_at_processing

    thresholds = [2.0, 0.0, -2.0, 500.0, 2.0]
    expected = calculate_threshold_durations(pd.concat([p.df for p in source], ignore_index=True), thresholds, "Q")
    actual, summary = build_sampled_po_closure_tables([tmp_path], thresholds, measurement_type="Q", locations=locations)
    pd.testing.assert_frame_equal(actual, expected)
    pd.testing.assert_frame_equal(summary, summarise_results(expected))
    assert (actual["Duration_Exceeding"] == 0).any()
    assert len(actual) < len(source) * 100


def test_stream_discards_previous_processors(po_files: list[Path], tmp_path: Path) -> None:
    def stream() -> Iterator[BaseProcessor]:
        for path in po_files:
            processor = _process(path)
            reference = ref(processor)
            yield processor
            del processor
            assert reference() is None, "writer retained the previous processed partition"

    assert write_processor_stream(stream(), tmp_path / "stream.parquetdir") == len(po_files)


@pytest.mark.parametrize(("batch_rows", "expected_batches"), [(4, [6, 3, 3]), (7, [6, 6, 3])])
def test_sampled_reduction_batches_complete_locations(
    tmp_path: Path, batch_rows: int, expected_batches: list[int]
) -> None:
    source = tmp_path / "Model_01p_00060m_TP01_PO.csv"
    source.write_text(
        "Dummy,Time,Q,q,H,Q,Q\nDummy,Time,D,A,B,A,C\nrow,0,0,2,-99999,0,-99999\nrow,1,4,3,2,2,2\nrow,2,-1,0,3,4,1\n",
        encoding="utf-8",
    )
    thresholds = [2.0, 0.0, -2.0, 2.0]
    expected = calculate_threshold_durations(_process(source).df, thresholds, "q")

    with (
        patch("ryan_library.orchestrators.tuflow.bounded_po._SAMPLED_REDUCTION_BATCH_ROWS", batch_rows),
        patch(
            "ryan_library.orchestrators.tuflow.bounded_po.calculate_threshold_durations",
            wraps=calculate_threshold_durations,
        ) as reduce_batch,
    ):
        actual, summary = build_sampled_po_closure_tables([tmp_path], thresholds, measurement_type="q")
        assert [len(call.args[0]) for call in reduce_batch.call_args_list] == expected_batches
        batches = [set(call.args[0]["Location"]) for call in reduce_batch.call_args_list]
        assert sum(map(len, batches)) == len({location for locations in batches for location in locations})
        missing, missing_summary = build_sampled_po_closure_tables([tmp_path], thresholds, measurement_type="V")
        assert reduce_batch.call_count == len(expected_batches)

    pd.testing.assert_frame_equal(actual, expected)
    pd.testing.assert_frame_equal(summary, summarise_results(expected))
    assert set(actual["Event_Status"]) == {"OK", "UNUSABLE"}
    assert missing.empty
    assert missing_summary.empty


def test_partial_population_and_interrupt_do_not_publish(po_files: list[Path], tmp_path: Path) -> None:
    bad = tmp_path / "Model_01p_00500m_TP99_PO.csv"
    bad.write_text("invalid", encoding="utf-8")
    destination = tmp_path / "bad.parquetdir"
    with pytest.raises(ValueError, match="failed validation"):
        export_po_parquet([tmp_path], destination)
    assert not destination.exists()
    assert not list(tmp_path.glob(".bad.parquetdir.*.staging"))

    def interrupted() -> Iterator[BaseProcessor]:
        yield _process(po_files[0])
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        write_processor_stream(interrupted(), destination)
    assert not destination.exists()
    assert not list(tmp_path.glob(".bad.parquetdir.*.staging"))


def test_freshness_and_no_clobber(po_files: list[Path], tmp_path: Path) -> None:
    destination = tmp_path / "stream.parquetdir"

    def changed() -> Iterator[BaseProcessor]:
        yield _process(po_files[0])
        po_files[0].write_text("changed after first partition", encoding="utf-8")
        yield _process(po_files[1])

    with pytest.raises((ValueError, OSError)):
        write_processor_stream(changed(), destination)
    assert not destination.exists()
    assert not list(tmp_path.glob(".stream.parquetdir.*.staging"))

    destination.mkdir()
    sentinel = destination / "keep.txt"
    sentinel.write_text("keep", encoding="utf-8")
    with pytest.raises(FileExistsError):
        write_processor_stream(changed(), destination)
    assert sentinel.read_text(encoding="utf-8") == "keep"


def test_empty_selection_and_duplicate_event_refused(po_files: list[Path], tmp_path: Path) -> None:
    destination = tmp_path / "none.parquetdir"
    with pytest.raises(ValueError, match="No processed input partitions"):
        export_po_parquet([tmp_path], destination, locations=["Absent"])
    assert not destination.exists()
    observations, summary = build_sampled_po_closure_tables([tmp_path], [0.0], locations=["Absent"])
    assert observations.empty
    assert summary.empty

    processor = _process(po_files[0])
    with patch(
        "ryan_library.orchestrators.tuflow.bounded_po._iter_po_processors", return_value=iter([processor, processor])
    ):
        with pytest.raises(ValueError, match="Duplicate PO event group"):
            build_sampled_po_closure_tables([tmp_path], [0.0], measurement_type="Q")


@pytest.mark.parametrize("threshold", [float("nan"), float("inf"), float("-inf")])
def test_nonfinite_threshold_refused_before_discovery(tmp_path: Path, threshold: float) -> None:
    with pytest.raises(ValueError, match="thresholds must be finite"):
        build_sampled_po_closure_tables([tmp_path / "missing"], [0.0, threshold])


def test_irregular_po_does_not_publish_a_dry_or_complete_duration(tmp_path: Path) -> None:
    source = tmp_path / "Model_01p_00060m_TP01_PO.csv"
    source.write_text("Dummy,Time,Q\nDummy,Time,A\nrow,0,0\nrow,1,2\nrow,10,5\n", encoding="utf-8")
    raw, summary = build_sampled_po_closure_tables([tmp_path], [1.0], measurement_type="Q")
    assert raw["Event_Status"].tolist() == ["UNUSABLE"]
    assert raw["Duration_Exceeding"].isna().all()
    assert summary["tp_population_status"].tolist() == ["UNUSABLE"]


@pytest.mark.parametrize("locations", [{"Bridge"}, {"Absent"}, {"A", "Bridge", "Z"}])
def test_selected_po_batch_parity(tmp_path: Path, locations: set[str]) -> None:
    """Discarded columns still contribute to health, dtypes and row offsets."""
    source = tmp_path / "Model_01p_00060m_TP01_PO.csv"
    source.write_text(
        "Dummy,Time,Q,U/S Structure Water Level,D/S Structure Water Level,Q,Q\n"
        "Dummy,Time,Z,Bridge,Bridge,A,A\n"
        "row,0,1,-99999,-99999,3,5\nrow,1,2,2,1,4,6\n"
        "row,2,1.25,3,2,**********,oops\nrow,3,1.5,4,3,,8\n",
        encoding="utf-8",
    )
    full = BaseProcessor.from_file(source, entity_filter=locations)
    full.process()
    full.discard_raw_dataframe()
    with patch("ryan_library.processors.tuflow.other_processors.POProcessor.POProcessor._BATCH_CELLS", 14):
        selected = process_file(source, entity_filters=locations)
    assert selected is not None
    pd.testing.assert_frame_equal(selected.df, full.df, check_exact=True)
    assert selected.rejection_reasons == full.rejection_reasons
    assert selected.source_entity_presence == full.source_entity_presence
    assert selected.input_health == full.input_health
    assert selected.filtered_empty == full.filtered_empty
    assert selected.raw_df.empty


@pytest.mark.parametrize("late", ["row,1,3,4", "row,2,3", "row,2,3,4,5", "row,bad,3,4"])
def test_selected_po_never_skips_late_bad_rows(tmp_path: Path, late: str) -> None:
    source = tmp_path / "Model_01p_00060m_TP01_PO.csv"
    source.write_text(f"Dummy,Time,Q,Q\nDummy,Time,A,B\nrow,0,1,2\nrow,1,2,3\n{late}\n", encoding="utf-8")
    with patch("ryan_library.processors.tuflow.other_processors.POProcessor.POProcessor._BATCH_CELLS", 8):
        for location in ("A", "Absent"):
            assert process_file(source, entity_filters={location}) is None
