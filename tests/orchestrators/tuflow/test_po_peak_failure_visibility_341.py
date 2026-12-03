"""Persistent, bounded PO processing diagnostics (#341)."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import concurrent.futures as cf
import json
import multiprocessing
import pickle
from functools import partial
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import pytest
from rich.console import Console

from ryan_library.functions.live_dashboard import LiveWorkflowDashboard
from ryan_library.orchestrators.tuflow import peak_check_po_csvs as peak


def test_failure_survives_recent_successes(tmp_path: Path) -> None:
    dashboard = LiveWorkflowDashboard(
        title="Peak checks", enabled=False, max_rows=3, columns=peak._QA_DASHBOARD_COLUMNS
    )
    dashboard.console = Console(width=100, height=30)
    dashboard.set_tasks([f"file_{i}_PO.csv" for i in range(20)])
    dashboard.set_failure_record_path(tmp_path / "failures.jsonl")
    dashboard.mark_finished(index=1, status="FAIL", detail="EMPTY_FILE")
    for index in range(2, 20):
        dashboard.mark_finished(index=index, status="OK")
    dashboard.mark_running(index=20)

    visible = dashboard._visible_tasks()
    assert len(visible) <= 3
    assert any(task.index == 1 and task.detail == "EMPTY_FILE" for task in visible)
    assert any(task.index == 20 and task.status == "RUNNING" for task in visible)
    assert len(dashboard._completed_order) == 3
    dashboard.set_tasks(["new"])
    assert dashboard._failure_record_path is None
    assert dashboard._visible_tasks()[0].status == "QUEUED"


@pytest.mark.parametrize(("width", "height"), [(100, 30), (45, 12)])
def test_omitted_count_and_record_path_with_bounded_rows(tmp_path: Path, width: int, height: int) -> None:
    output = StringIO()
    dashboard = LiveWorkflowDashboard(
        title="Peak checks", enabled=False, max_rows=3, columns=peak._QA_DASHBOARD_COLUMNS
    )
    dashboard.console = Console(file=output, width=width, height=height)
    path = tmp_path / "complete.jsonl"
    dashboard.set_tasks([f"bad_{i}" for i in range(6)])
    dashboard.set_failure_record_path(path)
    for index in range(1, 7):
        dashboard.mark_finished(index=index, status="FAIL", detail="Invalid input")

    visible = dashboard._visible_tasks()
    assert len(visible) <= dashboard._effective_max_rows() <= 3
    assert sum(task.status == "FAIL" for task in visible) == 1
    note = dashboard._failure_note(omitted=5)
    assert note is not None
    assert str(path) in note.plain
    dashboard.console.print(dashboard._render())
    assert "Failed files not shown: 5" in output.getvalue()
    assert len(output.getvalue().splitlines()) <= height


@pytest.mark.parametrize("enabled", [False, True])
def test_spawn_pool_retains_complete_failure_record_and_report_rows(
    tmp_path: Path, enabled: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TERM", "xterm")
    source = tmp_path / "source"
    source.mkdir()
    invalid = [source / f"bad_{index}_PO.csv" for index in range(2)]
    for path in invalid:
        path.write_text("", encoding="utf-8")
    for index in range(12):
        (source / f"valid_{index:02d}_PO.csv").write_text(
            "Dummy,Time,Q\n, (h),loc1\n0, 0.0,1.0\n1, 0.1,5.0\n2, 0.2,4.0\n", encoding="utf-8"
        )
    output_dir = tmp_path / "reports"
    # Actual workers, explicitly spawned even on POSIX; retain the production
    # Loguru queue and ordered/chunked ProcessPoolExecutor.map.
    spawn_context = multiprocessing.get_context("spawn")
    spawn_executor = partial(cf.ProcessPoolExecutor, mp_context=spawn_context)
    stream = StringIO()
    console = Console(file=stream, width=100, height=30, force_terminal=enabled)
    with (
        patch.object(peak.cf, "ProcessPoolExecutor", side_effect=spawn_executor),
        patch("ryan_library.functions.loguru_helpers.Queue", side_effect=spawn_context.Queue),
        patch("ryan_library.functions.loguru_helpers.Process", side_effect=spawn_context.Process),
        patch("ryan_library.functions.loguru_helpers.Event", side_effect=spawn_context.Event),
        patch("ryan_library.functions.live_dashboard._DashboardConsole", return_value=console),
        patch.object(peak, "ExcelExporter") as exporter,
        patch.object(peak, "setup_logger", wraps=peak.setup_logger) as setup_logger,
        patch.object(peak, "LiveWorkflowDashboard", wraps=peak.LiveWorkflowDashboard) as live_dashboard,
    ):
        assert (
            peak.main_processing(
                paths_to_process=[source],
                datatype_include=("Q",),
                max_workers=2,
                chunksize=2,
                output_dir=output_dir,
                use_live_dashboard=enabled,
                live_max_rows=3,
            )
            is False
        )
        exporter.return_value.save_to_excel.assert_called_once()
        report = exporter.return_value.save_to_excel.call_args.kwargs["data_frame"]
        assert len(report) == 14
        assert report["status"].tolist().count("EMPTY_FILE") == 2
        assert report["status"].tolist().count("WARN_1H") == 12
        assert setup_logger.call_args.kwargs["console_in_parent"] is enabled
        assert live_dashboard.call_args.kwargs["clear_before_exit"] is True

    if enabled:
        assert "Full failure record:" in stream.getvalue()
        assert "bad_0_PO.csv" in stream.getvalue()
    else:
        assert stream.getvalue() == ""

    records = list(output_dir.glob("po_peak_failures_*.jsonl"))
    assert len(records) == 1
    entries = [json.loads(line) for line in records[0].read_text(encoding="utf-8").splitlines()]
    assert [entry["path"] for entry in entries] == [str(path.absolute()) for path in invalid]
    assert [entry["index"] for entry in entries] == [1, 2]
    assert all("EMPTY_FILE" in entry["reason"] for entry in entries)


def test_fatal_worker_exception_keeps_identity_across_pickle(tmp_path: Path) -> None:
    path = tmp_path / "actual_PO.csv"
    with patch.object(peak, "analyze_peak_csv", side_effect=OSError("read failed")):
        config = peak.PeakCheckConfig(
            datatype_include=("Q",),
            datatype_case_sensitive=False,
            location_include=(),
            location_exclude=(),
            location_case_sensitive=False,
            warn_2hours=2.0,
            warn_1hour=1.0,
            flat_tol=1e-6,
        )
        with pytest.raises(peak._PeakWorkerError) as exc:
            peak._analyze_peak_worker(str(path), config)
    restored = pickle.loads(pickle.dumps(exc.value))  # noqa: S301 - trusted synthetic exception
    assert isinstance(restored, peak._PeakWorkerError)
    assert restored.path == str(path)
    assert restored.reason == "OSError: read failed"
