"""Require planned locations per PO file while retaining all available findings."""

from pathlib import Path
from unittest.mock import patch

import pytest

from ryan_library.functions.tuflow.po_timeseries_checks import add_missing_po_locations
from ryan_library.orchestrators.tuflow import peak_check_po_csvs as peak
from ryan_library.orchestrators.tuflow import tuflow_timeseries_stability as stability


@pytest.mark.parametrize("workflow", ["peak", "stability"])
def test_required_location_is_checked_per_file_after_filters(tmp_path: Path, workflow: str) -> None:
    module = peak if workflow == "peak" else stability
    complete = tmp_path / "Complete_PO.csv"
    missing = tmp_path / "Missing_PO.csv"
    rows = "Index,Time,Flow,Flow\n,(h),Pulse,Rise\n0,0,0,0\n1,1,2,1\n2,2,0,2\n3,3,0,3\n4,4,0,4\n"
    complete.write_text(rows, encoding="utf-8")
    missing.write_text(rows.replace("Flow,Flow", "Flow,Velocity"), encoding="utf-8")
    with patch.object(module, "ExcelExporter") as exporter:
        ok = module.main_processing(
            paths_to_process=[tmp_path],
            output_dir=tmp_path,
            use_live_dashboard=False,
            max_workers=1,
            datatype_include=("Flow",),
            required_po_locations=("pulse", "Rise", " RISE "),
        )
        assert ok is False
        report = exporter.return_value.save_to_excel.call_args.kwargs["data_frame"]
        assert len(report) == 4
        diagnostics = report[report["status"] == "MISSING_LOCATION"]
        assert diagnostics["location"].tolist() == ["Rise"]
        assert diagnostics["input_health"].tolist() == ["INVALID"]
        assert diagnostics["file"].tolist() == [str(missing)]
    if workflow == "peak":
        record = next(tmp_path.glob("po_peak_failures_*.jsonl")).read_text(encoding="utf-8")
        assert "MISSING_LOCATION" in record
        assert "Rise" in record


@pytest.mark.parametrize("workflow", ["peak", "stability"])
def test_required_locations_need_po_files(tmp_path: Path, workflow: str) -> None:
    module = peak if workflow == "peak" else stability
    assert (
        module.main_processing(paths_to_process=[tmp_path], use_live_dashboard=False, required_po_locations=("Rise",))
        is False
    )


def test_q_files_cannot_satisfy_required_po_locations(tmp_path: Path) -> None:
    (tmp_path / "Case_1d_Q.csv").write_text("Time,Rise\n0,1\n1,2\n", encoding="utf-8")
    assert (
        stability.main_processing(
            paths_to_process=[tmp_path],
            use_live_dashboard=False,
            required_po_locations=("Rise",),
            result_types=("PO", "Q"),
        )
        is False
    )


def test_location_diagnostics_preserve_existing_findings_and_case(tmp_path: Path) -> None:
    path = tmp_path / "Review_PO.csv"
    rows: list[dict[str, object]] = [{"location": "rise", "status": "UNSTABLE"}]
    add_missing_po_locations(rows, path=path, required=("Rise",), case_sensitive=True)
    assert [r["status"] for r in rows] == ["UNSTABLE", "MISSING_LOCATION"]
    rows.clear()
    add_missing_po_locations(rows, path=path, required=("Pulse", "Rise"), case_sensitive=False)
    assert [r["location"] for r in rows] == ["Pulse", "Rise"]
    rows = [{"status": "INVALID_TIME_AXIS"}]
    add_missing_po_locations(rows, path=path, required=("Rise",), case_sensitive=False)
    assert rows == [{"status": "INVALID_TIME_AXIS"}]
    with pytest.raises(ValueError, match="required_po_locations"):
        add_missing_po_locations(rows, path=path, required=(" ",), case_sensitive=False)
