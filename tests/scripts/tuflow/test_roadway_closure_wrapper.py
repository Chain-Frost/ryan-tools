"""Copied wrapper operational interval mode."""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

from ryan_library.orchestrators.tuflow.bounded_po import export_po_parquet


@pytest.mark.parametrize("use_snapshot", [False, True], ids=["native-csv", "parquet-snapshot"])
def test_copied_wrapper_po_interval_report(tmp_path: Path, use_snapshot: bool) -> None:
    root = Path(__file__).absolute().parents[3]
    script = root / "ryan-scripts/TUFLOW-python/po_and_timeseries/calculate_po_closure_durations.py"
    source = root / "tests/test_data/tuflow/tutorials/Module_09/results/M09_5m_05p_2hr_001_PO.csv"
    workdir = tmp_path / "reports"
    workdir.mkdir()
    target = workdir / script.name
    shutil.copy2(script, target)
    native_source = workdir / source.name
    snapshot_args: list[str] = []
    if use_snapshot:
        native_source = tmp_path / "native" / source.name
        native_source.parent.mkdir()
        snapshot_args = ["--po-parquet-snapshot", "inputs.parquetdir"]
    shutil.copy2(source, native_source)
    if use_snapshot:
        assert export_po_parquet([native_source.parent], workdir / "inputs.parquetdir") == 1
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(filter(None, (str(root), environment.get("PYTHONPATH", ""))))
    result = subprocess.run(
        [
            sys.executable,
            str(target),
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
            "--no-live-dashboard",
            "--no-pause",
            *snapshot_args,
        ],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=90,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    event = pd.read_csv(next(workdir.glob("*_closure_events.csv")))
    assert set(event["source"]) == {str(native_source)}
    assert set(event["source_directory"]) == {str(native_source.parent)}
    assert event["closure_count"].tolist() == [2]
    assert event["total_hours"].tolist() == pytest.approx([0.3097574619321163], rel=0, abs=1e-12)
