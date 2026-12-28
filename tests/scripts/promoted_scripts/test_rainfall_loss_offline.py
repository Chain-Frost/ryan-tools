"""Offline wrapper checks with maintained readers and explicit loss schedules."""

from __future__ import annotations

import csv
import json
import runpy
import socket
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

ROOT = Path(__file__).absolute().parents[3]
SCRIPT = ROOT / "ryan-scripts/hydrology-python/screen_rainfall_losses.py"
ARR = ROOT / "tests/functions/hydrology/fixtures/arr_cached"


@pytest.fixture
def offline_arguments(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[list[str]]:
    pytest.importorskip("pytuflow.arr.api_client")
    monkeypatch.chdir(tmp_path)
    attempted_connections: list[object] = []

    def unexpected_connection(_socket: socket.socket, address: object) -> None:
        attempted_connections.append(address)
        msg = "Offline rainfall screening attempted a network connection"
        raise AssertionError(msg)

    monkeypatch.setattr(socket.socket, "connect", unexpected_connection)
    yield [
        str(SCRIPT),
        "--working-directory",
        str(tmp_path),
        "--offline",
        "--no-pause",
        "--point-tp",
        str(ARR / "point.csv"),
        "--areal-tp",
        str(ARR / "areal.csv"),
        "--arf-override",
        "1",
        "--aep",
        "50%",
        "1%",
        "--duration",
        "60",
        "120",
        "720",
        "--csv-report",
        "report.csv",
        "--losses-json",
        "losses.json",
    ]
    assert attempted_connections == []


def _source_arguments(source: str, directory: Path) -> list[str]:
    if source == "arr":
        return ["--source", "arr", "--arr-response", str(ARR / "baseline.json")]
    pytest.importorskip("pyrorb.bom_ifd")
    (directory / "bom.csv").write_text(
        "All Design Rainfall Depth (mm)\n"
        "Duration,Duration in min,1%,50%\n"
        "1 hour,60,100,45\n"
        "2 hours,120,125,50\n"
        "12 hours,720,180,67\n",
        encoding="utf-8",
    )
    return ["--source", "bom", "--ifd", "bom.csv", "--storm-mode", "main-burst-only"]


def _run(monkeypatch: pytest.MonkeyPatch, arguments: list[str]) -> int | str | None:
    monkeypatch.setattr(sys, "argv", arguments)
    with pytest.raises(SystemExit) as exited:
        runpy.run_path(str(SCRIPT), run_name="__main__")
    return exited.value.code


@pytest.mark.parametrize("source", ["bom", "arr"])
def test_offline_mixed_schedule_and_loss_timing(
    source: str,
    offline_arguments: list[str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (tmp_path / "losses.json").write_text(
        json.dumps(
            {
                "50%": {"il_mm": 60, "cl_mm_per_hour": 5},
                "1%": {
                    "60": {"il_mm": 25, "cl_mm_per_hour": 18},
                    "720": {"il_mm": 25, "runoff_coefficient": 0.2},
                },
            }
        ),
        encoding="utf-8",
    )
    report = tmp_path / "report.csv"
    arguments = [*offline_arguments, *_source_arguments(source, tmp_path)]
    if source == "bom":
        arguments.extend(["--bom-preburst-depth", "3"])
    totals: list[float] = []
    for timing in ("fractional", "full_increment"):
        assert _run(monkeypatch, [*arguments, "--loss-timing", timing]) == 0
        output = capsys.readouterr()
        assert "Missing TPs for 120 min" in output.err
        assert "NOT DROP" in output.err
        with report.open(newline="", encoding="utf-8") as handle:
            rows = {(row["aep"], row["duration_min"]): row for row in csv.DictReader(handle)}
        report.unlink()
        assert set(rows) == {("1%", "60"), ("1%", "720"), ("50%", "60"), ("50%", "720")}
        shift = 3 if source == "bom" else 0
        assert rows["1%", "60"]["loss_parameters"] == f"IL {25 - shift}; CL 18"
        assert rows["1%", "720"]["loss_parameters"] == f"IL {25 - shift}; C 0.2"
        assert rows["50%", "60"]["loss_parameters"] == f"IL {60 - shift}; CL 5"
        assert rows["1%", "60"]["decision"] == "KEEP"
        totals.append(float(rows["1%", "60"]["max_tp_total_excess_mm"]))
    assert totals[0] > totals[1] > 0


@pytest.mark.parametrize("source", ["bom", "arr"])
@pytest.mark.parametrize("malformed", [False, True])
def test_offline_failures_leave_no_report(
    source: str,
    malformed: bool,
    offline_arguments: list[str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (tmp_path / "losses.json").write_text(
        '{"1%": {"060": {"il_mm": 25, "cl_mm_per_hour": 18}}}' if malformed else "{}",
        encoding="utf-8",
    )
    arguments = [
        *offline_arguments,
        *_source_arguments(source, tmp_path),
        "--duration",
        "120",
        "--il",
        "25",
        "--cl",
        "18",
    ]
    assert _run(monkeypatch, arguments) == 1
    output = capsys.readouterr()
    diagnostic = output.err + output.out
    expected = "Invalid duration key" if malformed else "No selected durations have applicable TPs"
    assert expected in diagnostic
    assert not (tmp_path / "report.csv").exists()


def test_bom_offline_keeps_unresolved_events_without_losses(
    offline_arguments: list[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "losses.json").write_text("{}", encoding="utf-8")
    assert _run(monkeypatch, [*offline_arguments, *_source_arguments("bom", tmp_path)]) == 0
    with (tmp_path / "report.csv").open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == 4
    assert {row["decision"] for row in rows} == {"UNRESOLVED"}
