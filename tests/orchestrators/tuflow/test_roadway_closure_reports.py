"""PO closure report assembly and protected operational publication."""

from dataclasses import replace
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from ryan_library.functions.hydrology.aatoc_selection import TPStatistic
from ryan_library.functions.hydrology.roadway_closure import TrafficabilityPolicy
from ryan_library.functions.tuflow.roadway_closure_reports import (
    POAnnualisationOptions,
    POIntervalOptions,
    build_po_interval_tables,
)
from ryan_library.functions.tuflow.tuflow_common import process_file
from ryan_library.orchestrators.tuflow import closure_durations
from ryan_library.processors.tuflow.processor_collection import ProcessorCollection


def _event(aep: str, values: list[float], *, directory: str = "inputs") -> pd.DataFrame:
    return pd.DataFrame(
        {
            "directory_path": directory,
            "path": f"{directory}/{aep}.csv",
            "trim_runcode": "Existing",
            "Location": "Road",
            "aep_text": aep,
            "duration_text": "0060m",
            "tp_text": "TP01",
            "Type": "Flow",
            "Time": [0.0, 1.0, 2.0],
            "Value": values,
        }
    )


def _options(*, annualise: bool = False) -> POIntervalOptions:
    annualisation = (
        POAnnualisationOptions(
            {"10p": 0.1, "50p": 0.5},
            {"0060m": 1.0},
            ("TP01",),
            "upper_median",
            "annual_maximum_aep",
            2.0,
            0.5,
            "Synthetic complete cohort and explicit tails",
        )
        if annualise
        else None
    )
    return POIntervalOptions(TrafficabilityPolicy("discharge", 1.0, "Test only"), 1.0, annualisation=annualisation)


def test_dry_and_closed_events_and_annualisation() -> None:
    frame = pd.concat([_event("10p", [0, 2, 0]), _event("50p", [0, 0, 0])], ignore_index=True)
    tables = build_po_interval_tables(
        frame, measurement_type="Flow", options=_options(annualise=True), source_complete=True
    )
    assert tables["Closure_Events"]["total_hours"].tolist() == [1.0, 0.0]
    assert tables["Closure_Intervals"]["duration_hours"].tolist() == [1.0]
    assert tables["Closure_Intervals"]["source"].tolist() == ["inputs/10p.csv"]
    assert tables["Annual_Closure"]["integrated_hours_per_year"].tolist() == pytest.approx([0.35])
    assert tables["Annual_Closure"]["complete"].tolist() == [True]
    assert tables["Critical_Durations"]["representative_tp"].tolist() == ["TP01", "TP01"]


@pytest.mark.parametrize(
    ("statistic", "closure_hours", "representative"),
    [("median", 0.5, None), ("median_lower", 0, "TP02"), ("median_upper", 1, "TP01")],
)
def test_annualisation_reports_selected_statistic_and_member(
    statistic: TPStatistic, closure_hours: float, representative: str | None
) -> None:
    moist = _event("10p", [0, 2, 0])
    dry = _event("10p", [0, 0, 0]).assign(tp_text="TP02", path="inputs/10p_TP02.csv")
    frequent = _event("50p", [0, 0, 0])
    frequent_second = frequent.assign(tp_text="TP02", path="inputs/50p_TP02.csv")
    options = _options(annualise=True)
    assert options.annualisation is not None
    settings = replace(options.annualisation, expected_tps=("TP01", "TP02"), tp_statistic=statistic)
    tables = build_po_interval_tables(
        pd.concat([moist, dry, frequent, frequent_second], ignore_index=True),
        measurement_type="Flow",
        options=replace(options, annualisation=settings),
        source_complete=True,
    )
    critical = tables["Critical_Durations"]
    assert critical["tp_statistic"].tolist() == [statistic, statistic]
    assert critical["closure_hours"].tolist() == [closure_hours, 0]
    assert critical["representative_tp"].tolist()[0] == representative


@pytest.mark.parametrize("problem", ["missing", "censored", "other_directory", "invalid"])
def test_unqualified_design_cohort_is_refused(problem: str) -> None:
    rare = _event("10p", [0, 2, 2] if problem == "censored" else [0, 2, 0])
    frequent = _event(
        "50p",
        [0, float("nan"), 0] if problem == "invalid" else [0, 0, 0],
        directory="other" if problem == "other_directory" else "inputs",
    )
    frame = rare if problem == "missing" else pd.concat([rare, frequent], ignore_index=True)
    with pytest.raises(ValueError):
        build_po_interval_tables(frame, measurement_type="Flow", options=_options(annualise=True), source_complete=True)


def test_dry_interval_table_has_schema() -> None:
    tables = build_po_interval_tables(
        _event("50p", [0, 0, 0]), measurement_type="Flow", options=_options(), source_complete=True
    )
    assert tables["Closure_Intervals"].empty
    assert "duration_hours" in tables["Closure_Intervals"].columns
    assert tables["Closure_Events"]["total_hours"].tolist() == [0.0]


def test_operational_report_uses_shared_publication(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    collection = MagicMock()
    processor = MagicMock()
    processor.processed = True
    processor.rejected_samples = 0
    processor.input_health = "OK"
    processor.data_type = "PO"
    processor.df = _event("10p", [0, 2, 0])
    collection.processors = [processor]
    with patch.object(closure_durations, "bulk_read_and_merge_tuflow_csv", return_value=collection):
        assert closure_durations.run_closure_durations(
            paths=[tmp_path], interval_options=_options(), use_live_dashboard=False, export_mode="parquet"
        )
    event_csv = next(tmp_path.glob("*_closure_events.csv"))
    interval_csv = next(tmp_path.glob("*_closure_intervals.csv"))
    assert pd.read_csv(event_csv)["total_hours"].tolist() == [1.0]
    assert pd.read_csv(interval_csv)["duration_hours"].tolist() == [1.0]
    assert not list(tmp_path.glob("*_durex.csv"))


def test_partial_source_does_not_publish(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    collection = MagicMock()
    processor = MagicMock()
    processor.processed = True
    processor.rejected_samples = 1
    processor.input_health = "PARTIAL"
    processor.file_path = Path("partial_PO.csv")
    collection.processors = [processor]
    with (
        patch.object(closure_durations, "bulk_read_and_merge_tuflow_csv", return_value=collection),
        pytest.raises(ValueError, match="partial or invalid"),
    ):
        closure_durations.run_closure_durations(paths=[tmp_path], interval_options=_options(), use_live_dashboard=False)
    assert not list(tmp_path.glob("*_closure_*.csv"))


def test_unverified_frame_cannot_publish_dry_closure() -> None:
    with pytest.raises(ValueError, match="verified complete"):
        build_po_interval_tables(
            _event("50p", [0, 0, 0]), measurement_type="Flow", options=_options(), source_complete=False
        )


@pytest.mark.parametrize("problem", ["stale", "partial"])
def test_unverified_snapshot_does_not_publish(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, problem: str) -> None:
    monkeypatch.chdir(tmp_path)
    source = tmp_path / "Model_10p_00060m_TP01_PO.csv"
    middle_value = "**********" if problem == "partial" else "2"
    rows = f"Descriptor,Time,Flow\nLocation,Time,Road\nrow,0,0\nrow,1,{middle_value}\nrow,2,0\n"
    source.write_text(rows, encoding="utf-8")
    processor = process_file(source)
    assert processor is not None
    assert processor.processed
    assert processor.input_health == ("PARTIAL" if problem == "partial" else "OK")
    collection = ProcessorCollection()
    collection.add_processor(processor)
    snapshot = tmp_path / "inputs.parquetdir"
    collection.to_parquet(snapshot)
    if problem == "stale":
        source.write_text(rows + "row,3,0\n", encoding="utf-8")
    reason = "partial or invalid" if problem == "partial" else "source has changed"
    with pytest.raises(ValueError, match=reason):
        closure_durations.run_closure_durations(
            po_parquet_snapshot=snapshot, interval_options=_options(), use_live_dashboard=False
        )
    assert not list(tmp_path.glob("*_closure_*.csv"))


def test_snapshot_requires_interval_and_excludes_csv_paths(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="requires interval mode"):
        closure_durations.run_closure_durations(po_parquet_snapshot=tmp_path)
    with pytest.raises(ValueError, match="replaces native CSV paths"):
        closure_durations.run_closure_durations(
            paths=[tmp_path], po_parquet_snapshot=tmp_path, interval_options=_options()
        )
