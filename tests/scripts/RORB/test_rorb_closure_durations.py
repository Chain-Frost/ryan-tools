"""Tests for the active RORB closure-duration orchestrator."""

# Unit tests intentionally exercise the implementation helpers under test.
# pyright: reportPrivateUsage=false

from collections.abc import Iterator
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from ryan_library.functions import excel_export
from ryan_library.functions.RORB.read_rorb_files import analyze_hydrograph
from ryan_library.orchestrators.rorb import closure_durations
from tests.functions.RORB.test_readers import batch_text, csv_text


@pytest.fixture
def mock_batch_data():
    return pd.DataFrame(
        {"AEP": ["1%"], "Duration": ["24h"], "TPat": [1], "csv": ["path/to/hydro.csv"], "Path": ["path/to/batch.out"]}
    )


@pytest.fixture
def mock_hydro_results():
    return pd.DataFrame(
        {
            "AEP": ["1%"],
            "Duration": ["24h"],
            "TP": [1],
            "Location": ["Loc1"],
            "ThresholdFlow": [10.0],
            "Duration_Exceeding": [5.0],
            "out_path": ["path/to/batch.out"],
        }
    )


def test_collect_batch_data_success(mock_batch_data: pd.DataFrame):
    with patch("ryan_library.orchestrators.rorb.closure_durations.find_batch_files") as mock_find:
        with patch("ryan_library.orchestrators.rorb.closure_durations.parse_batch_output") as mock_parse:
            mock_find.return_value = [Path("batch.out")]
            mock_parse.return_value = mock_batch_data

            df = closure_durations._collect_batch_data([Path()])

            assert not df.empty
            assert len(df) == 1
            mock_find.assert_called_once()
            mock_parse.assert_called_once()


def test_collect_batch_data_empty():
    with patch("ryan_library.orchestrators.rorb.closure_durations.find_batch_files") as mock_find:
        mock_find.return_value = []

        df = closure_durations._collect_batch_data([Path()])

        assert df.empty


def test_process_hydrographs_success(mock_batch_data: pd.DataFrame, mock_hydro_results: pd.DataFrame):
    with patch("ryan_library.orchestrators.rorb.closure_durations.analyze_hydrograph") as mock_analyze:
        mock_analyze.return_value = mock_hydro_results

        df = closure_durations._process_hydrographs(mock_batch_data, [10.0])

        assert not df.empty
        assert len(df) == 1
        mock_analyze.assert_called_once()


def test_summarise_results(mock_hydro_results: pd.DataFrame):
    summary = closure_durations._summarise_results(mock_hydro_results)

    assert not summary.empty
    assert summary.iloc[0]["Central_Value"] == 5.0
    assert summary.iloc[0]["Critical_Tp"] == 1


@pytest.fixture
def report_folder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mock_batch_data: pd.DataFrame, mock_hydro_results: pd.DataFrame
) -> Iterator[Path]:
    monkeypatch.chdir(tmp_path)
    mock_hydro_results.index = pd.Index([7], name="source_row")
    with (
        patch.object(closure_durations, "setup_logger"),
        patch.object(closure_durations, "_collect_batch_data", return_value=mock_batch_data),
        patch.object(closure_durations, "_process_hydrographs", return_value=mock_hydro_results),
        patch.object(closure_durations, "datetime") as clock,
    ):
        clock.now.return_value.strftime.return_value = "20261223-1200"
        yield tmp_path


def test_run_closure_durations_success(report_folder: Path, mock_hydro_results: pd.DataFrame) -> None:
    closure_durations.run_closure_durations(thresholds=[10])
    outputs = {path.name: path.read_bytes() for path in report_folder.iterdir()}
    assert set(outputs) == {
        f"20261223-1200_{suffix}" for suffix in ("batchouts.csv", "durex.parquet.gzip", "durex.csv", "QvsTexc.csv")
    }
    raw = pd.read_parquet(report_folder / "20261223-1200_durex.parquet.gzip")
    pd.testing.assert_frame_equal(raw, mock_hydro_results.reset_index(drop=True))
    assert pd.read_csv(report_folder / "20261223-1200_QvsTexc.csv").iloc[0]["Central_Value"] == 5
    with pytest.raises(FileExistsError):
        closure_durations.run_closure_durations(thresholds=[15])
    assert outputs == {path.name: path.read_bytes() for path in report_folder.iterdir()}


@pytest.mark.parametrize("thresholds", [[], [1.0, float("nan")], [float("inf")], [float("-inf")]])
def test_invalid_thresholds_precede_io(
    thresholds: list[float], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    with (
        patch.object(closure_durations, "require_result_readers") as readers,
        pytest.raises(ValueError, match="threshold"),
    ):
        closure_durations.run_closure_durations(thresholds=thresholds)
    readers.assert_not_called()
    with pytest.raises(ValueError, match="threshold"):
        analyze_hydrograph("1%", "24h", 1, Path("missing.csv"), Path("batch.out"), thresholds)
    assert not list(tmp_path.iterdir())


def test_hourly_hydrograph_replay(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "model_batch.out").write_text(batch_text(), encoding="utf-8")
    name = "model_ aep20_du24hourtp2"
    (tmp_path / f"{name}.csv").write_text(csv_text(name), encoding="utf-8")
    with patch.object(closure_durations, "setup_logger"):
        closure_durations.run_closure_durations(thresholds=[5, 15], pool_size=1)
    summary = pd.read_csv(next(tmp_path.glob("*_QvsTexc.csv")))
    assert summary["Central_Value"].tolist() == [1.0, 0.0]
    assert summary["ThresholdFlow"].tolist() == [5.0, 15.0]


def test_tuflow_raw_collision_prevents_entire_export(report_folder: Path) -> None:
    other = report_folder / "20261223-1200_durex.csv"
    other.write_bytes(b"TUFLOW result")
    with pytest.raises(FileExistsError):
        closure_durations.run_closure_durations()
    assert list(report_folder.iterdir()) == [other]
    assert other.read_bytes() == b"TUFLOW result"


def test_failed_last_write_publishes_nothing(report_folder: Path) -> None:
    with patch.object(pd.DataFrame, "to_csv", autospec=True) as writer:
        # Write both earlier stages so the batch progresses to the summary.
        def write_csv(frame: pd.DataFrame, path_or_buf: Path, *, index: bool) -> None:
            assert not index
            if "Central_Value" in frame.columns:
                msg = "full"
                raise OSError(msg)
            path_or_buf.write_bytes(b"complete")

        writer.side_effect = write_csv
        with pytest.raises(OSError, match="full"):
            closure_durations.run_closure_durations()
    assert writer.call_count == 3
    assert not list(report_folder.iterdir())


@pytest.mark.parametrize("collision", ["batchouts.csv", "QvsTexc.csv"])
def test_concurrent_writer_keeps_its_file(report_folder: Path, collision: str) -> None:
    publish = excel_export._publish_staged_report

    def race(staged: Path, destination: Path) -> None:
        if destination.name.endswith(collision):
            destination.write_bytes(b"concurrent")
        publish(staged, destination)

    with (
        patch.object(excel_export, "_publish_staged_report", side_effect=race),
        pytest.raises(FileExistsError) as error,
    ):
        closure_durations.run_closure_durations()
    other = report_folder / f"20261223-1200_{collision}"
    assert other.read_bytes() == b"concurrent"
    if collision == "batchouts.csv":
        assert list(report_folder.iterdir()) == [other]
    else:
        # The exporter reports completed files and never unlinks a public path.
        assert any("already published reports retained" in note for note in error.value.__notes__)
        assert len(list(report_folder.iterdir())) == 4
        assert not list(report_folder.glob(".ryan-export-*"))
        assert "QvsTexc" not in " ".join(error.value.__notes__)


def test_run_closure_durations_no_data():
    with patch("ryan_library.orchestrators.rorb.closure_durations.setup_logger"):
        with patch("ryan_library.orchestrators.rorb.closure_durations._collect_batch_data") as mock_collect:
            mock_collect.return_value = pd.DataFrame()

            closure_durations.run_closure_durations()

            mock_collect.assert_called_once()
