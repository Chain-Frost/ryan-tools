"""Exercise the TUFLOW user activity command line against local log files."""

import runpy
import sys
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import pytest

from ryan_library.orchestrators.tuflow import tuflow_user_activity

SCRIPT = (
    Path(__file__).absolute().parents[3] / "ryan-scripts/TUFLOW-python/log_processing/check_tuflow_user_activity.py"
)


def test_reports_local_starts_without_querying_codemeter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    user = tmp_path / "Engineer.Name"
    user.mkdir()
    started = datetime.now() - timedelta(minutes=30)
    log = user / "_ All TUFLOW Simulations.log"
    entry = (
        f"{started:%Y-%b-%d %H:%M} Don: 0001 LOC 1/2 HOST Build: test "
        f'Started: Review_Model test.tcf "{tmp_path / "missing.tlf"}"\n'
    )
    log.write_text(entry, encoding="utf-8")
    fetch = Mock()
    monkeypatch.setattr(tuflow_user_activity, "fetch_codemeter_snapshot", fetch)
    monkeypatch.setattr(
        sys,
        "argv",
        [str(SCRIPT), "--log-root", str(tmp_path), "--recent-hours", "2", "--no-codemeter", "--no-pause"],
    )

    with pytest.raises(SystemExit) as raised:
        runpy.run_path(str(SCRIPT), run_name="__main__")

    assert raised.value.code == 0
    report = capsys.readouterr().out
    assert "Window: last 2 hours" in report
    assert "SELECTED SIMULATION STARTS" in report
    assert any("UNKNOWN" in row and "Review_Model" in row for row in report.splitlines())
    fetch.assert_not_called()
    assert log.read_text(encoding="utf-8") == entry


def test_reports_missing_log_root_and_returns_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    missing = tmp_path / "missing logs"
    monkeypatch.setattr(sys, "argv", [str(SCRIPT), "--log-root", str(missing), "--no-codemeter", "--no-pause"])

    with pytest.raises(SystemExit) as raised:
        runpy.run_path(str(SCRIPT), run_name="__main__")

    assert raised.value.code == 1
    assert f"ERROR: TUFLOW log folder does not exist: {missing}" in capsys.readouterr().err
    assert not missing.exists()
