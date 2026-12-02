"""PO selection preserves full-source validity and sorted row provenance (#229)."""

from pathlib import Path

import pandas as pd
import pytest

from ryan_library.processors.tuflow.other_processors.POProcessor import POProcessor


@pytest.mark.parametrize("selection", [{"A"}, {"B"}, {"C"}, {"A", "C"}, {"A", "B", "C", "Dry", "Rejected"}])
def test_selected_po_matches_full_parse(tmp_path: Path, selection: set[str]) -> None:
    path = tmp_path / "Model_01p_00120m_TP01_PO.csv"
    # Intentionally unsorted headers, duplicate location/type, mixed numeric
    # dtypes, missing values, real zero and negative Q, and a dry level.
    path.write_text(
        "Dummy,Time,Q,H,Q,Q,Q,H,Q\n"
        "Dummy,Time,C,A,B,A,B,Dry,Rejected\n"
        "row,0,-2,10.25,1,0,6,-99999,inf\n"
        "row,1,0,11.25,2,,7,-99999,inf\n"
        "row,2,3,12.25,-1,5,8,-99999,inf\n",
        encoding="utf-8",
    )
    baseline = POProcessor(file_path=path)
    baseline.process()
    candidate = POProcessor(file_path=path, entity_filter=frozenset(selection))
    candidate.process()

    expected = baseline.df.loc[baseline.df["Location"].isin(selection)]
    pd.testing.assert_frame_equal(candidate.df, expected)
    pd.testing.assert_frame_equal(candidate.raw_df, baseline.raw_df)
    assert candidate.processed
    assert candidate.applied_entity_filter == frozenset(selection)
    assert candidate.input_health == baseline.input_health
    assert candidate.rejected_samples == baseline.rejected_samples
    assert candidate.rejection_reasons == baseline.rejection_reasons
    assert candidate.source_locations == baseline.source_locations
    assert candidate.usable_source_locations == baseline.usable_source_locations


@pytest.mark.parametrize(("selection", "invalid"), [("Dry", True), ("Rejected", True), ("Absent", False)])
def test_selection_outcome_and_full_source_evidence(tmp_path: Path, selection: str, invalid: bool) -> None:
    path = tmp_path / "Model_01p_00120m_TP01_PO.csv"
    path.write_text(
        "Dummy,Time,H,Q,Q\n"
        "Dummy,Time,Dry,Rejected,Wet\n"
        "row,0,-99999,inf,0\n"
        "row,1,-99999,inf,-1\n",
        encoding="utf-8",
    )
    processor = POProcessor(file_path=path, entity_filter=frozenset({selection}))
    processor.process()
    assert processor.source_locations == frozenset({"Dry", "Rejected", "Wet"})
    assert processor.usable_source_locations == frozenset({"Wet"})
    assert processor.rejected_samples == 4
    assert (processor.input_health == "INVALID") is invalid
    assert processor.filtered_empty is (not invalid)
    if selection == "Dry":
        assert processor.processed
        assert processor.df["Value"].tolist() == [-99999.0, -99999.0]
        assert processor.df["AbsValue"].isna().all()
    else:
        assert not processor.processed
        assert processor.df.empty
        assert "AbsValue" in processor.df.columns


def test_reprocess_after_changed_selection(tmp_path: Path) -> None:
    path = tmp_path / "Model_01p_00120m_TP01_PO.csv"
    path.write_text("Dummy,Time,Q,Q\nDummy,Time,A,B\nrow,0,2,3\nrow,1,4,5\n", encoding="utf-8")
    processor = POProcessor(file_path=path, entity_filter=frozenset({"A"}))
    processor.process()
    assert processor.df["Value"].tolist() == [2.0, 4.0]
    processor.entity_filter = frozenset({"B"})
    processor.process()
    assert processor.df["Value"].tolist() == [3.0, 5.0]
    assert processor.source_locations == frozenset({"A", "B"})
    assert processor.usable_source_locations == frozenset({"A", "B"})
    assert processor.rejected_samples == 0
    assert processor.processed
