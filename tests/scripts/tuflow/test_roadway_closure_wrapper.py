"""Copied wrapper operational interval mode."""

import os
import shutil
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pandas as pd
import pytest
from openpyxl import load_workbook

from ryan_library.orchestrators.tuflow.bounded_po import export_po_parquet

ROOT = Path(__file__).absolute().parents[3]
SCRIPT = ROOT / "ryan-scripts/TUFLOW-python/po_and_timeseries/calculate_po_closure_durations.py"


def _run_wrapper(target: Path, cwd: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(filter(None, (str(ROOT), environment.get("PYTHONPATH", ""))))
    return subprocess.run(
        [sys.executable, str(target), *arguments, "--no-live-dashboard", "--no-pause"],
        cwd=cwd,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=90,
    )


@pytest.mark.parametrize("use_snapshot", [False, True], ids=["native-csv", "parquet-snapshot"])
def test_copied_wrapper_po_interval_report(tmp_path: Path, use_snapshot: bool) -> None:
    source = ROOT / "tests/test_data/tuflow/tutorials/Module_09/results/M09_5m_05p_2hr_001_PO.csv"
    workdir = tmp_path / "reports"
    workdir.mkdir()
    target = workdir / SCRIPT.name
    shutil.copy2(SCRIPT, target)
    native_source = workdir / source.name
    snapshot_args: list[str] = []
    if use_snapshot:
        native_source = tmp_path / "native" / source.name
        native_source.parent.mkdir()
        snapshot_args = ["--po-parquet-snapshot", "inputs.parquetdir"]
    shutil.copy2(source, native_source)
    if use_snapshot:
        assert export_po_parquet([native_source.parent], workdir / "inputs.parquetdir") == 1
    result = _run_wrapper(
        target,
        tmp_path,
        "--working-directory",
        str(workdir),
        "--closure-method",
        "linear",
        "--thresholds",
        "50",
        "--max-gap-hours",
        "0.017",
        "--policy-description",
        "Native test only",
        "--export-mode",
        "parquet",
        *snapshot_args,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    event = pd.read_csv(next(workdir.glob("*_closure_events.csv")))
    assert set(event["source"]) == {str(native_source)}
    assert set(event["source_directory"]) == {str(native_source.parent)}
    assert event["closure_count"].tolist() == [2]
    assert event["total_hours"].tolist() == pytest.approx([0.3097574619321163], rel=0, abs=1e-12)


def test_copied_wrapper_sampled_lower_middle_report(tmp_path: Path) -> None:
    target = tmp_path / SCRIPT.name
    shutil.copy2(SCRIPT, target)
    for tp, flow in (("TP01", 0), ("TP02", 4)):
        (tmp_path / f"Synthetic_01.00p_00120m_{tp}_PO.csv").write_text(
            f"Descriptor,Time,Flow\nLocation,Time,C01\nrow,0,0\nrow,1,{flow}\n", encoding="utf-8"
        )
    result = _run_wrapper(target, tmp_path, "--median-rank", "lower_middle", "--thresholds", "1")
    assert result.returncode == 0, result.stdout + result.stderr
    path = next(tmp_path.glob("*_closure_durations.xlsx"))
    with closing(load_workbook(path, read_only=True, data_only=True)) as workbook:
        columns, values = workbook["Summary"].iter_rows(values_only=True)
        row = dict(zip(map(str, columns), values, strict=True))
        metadata = {
            str(item[1]): str(item[2])
            for item in workbook["data-dictionary"].iter_rows(values_only=True)
            if item[0] == "metadata"
        }
    assert row["Central_Value"] == row["Closest_Value"] == 0
    assert row["Critical_Tp"] == row["Closest_Tpcrit"] == "TP01"
    assert row["Average_Value"] == 0.5
    assert "Actual lower-middle temporal-pattern" in metadata["Central_Value"]
