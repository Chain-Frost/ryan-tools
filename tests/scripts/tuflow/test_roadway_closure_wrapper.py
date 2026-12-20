"""Copied wrapper operational interval mode."""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest


def test_copied_wrapper_native_interval_report(tmp_path: Path) -> None:
    root = Path(__file__).absolute().parents[3]
    script = root / "ryan-scripts/TUFLOW-python/po_and_timeseries/calculate_po_closure_durations.py"
    source = root / "tests/test_data/tuflow/tutorials/Module_09/results/M09_5m_05p_2hr_001_PO.csv"
    target = tmp_path / script.name
    shutil.copy2(script, target)
    shutil.copy2(source, tmp_path / source.name)
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(filter(None, (str(root), environment.get("PYTHONPATH", ""))))
    result = subprocess.run(
        [
            sys.executable,
            str(target),
            "--working-directory",
            str(tmp_path),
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
        ],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=90,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    event = pd.read_csv(next(tmp_path.glob("*_closure_events.csv")))
    assert event["closure_count"].tolist() == [2]
    assert event["total_hours"].tolist() == pytest.approx([0.3097574619321163], rel=0, abs=1e-12)
