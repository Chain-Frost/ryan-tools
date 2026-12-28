"""Copied legacy rainfall extractor and published boundary CLI regressions."""

import csv
import shutil
import subprocess
import sys
from pathlib import Path

SOURCE = Path(__file__).absolute().parents[2] / "ryan-scripts" / "RORB-python" / "extract_rainfall-to-TUFLOW.py"


def _run(tmp_path: Path, *args: str) -> subprocess.CompletedProcess[str]:
    script = tmp_path / SOURCE.name
    shutil.copy2(SOURCE, script)
    return subprocess.run(
        [sys.executable, str(script), *args],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )


def test_copied_boundary_export_preserves_printed_intervals(tmp_path: Path) -> None:
    source = tmp_path / "synthetic.out"
    original = (
        b"RORBWin Output File\nProgram version 6.52\nVector file : synthetic.catg\n"
        b"Time increment (hours)= 0.125\nRainfall times: 2 5\n"
        b"Rainfall, mm, in time inc. following time shown\n Time Sub-\n Catch Area\n Incs ment A B\n\n"
        b"2 2.125 3.00 1.25\n3 0.000 0.00 0.00\n4 3.375 1.25 5.50\n\n"
        b"Tot. 5.500 4.25 6.75\nRouting results:\n"
    )
    source.write_bytes(original)
    output = tmp_path / "rain.csv"
    args = (
        "--boundary",
        str(source),
        str(output),
        "--kind",
        "gross",
        "--column",
        "Subarea_A_mm",
        "--column",
        "Subarea_B_mm",
    )
    result = _run(tmp_path, *args)
    assert result.returncode == 0, result.stderr
    assert output.read_text(encoding="utf-8") == (
        "Time_hours,Subarea_A_mm,Subarea_B_mm\n"
        "0.250,0,0\n0.375,3.00,1.25\n0.500,0.00,0.00\n0.625,1.25,5.50\n0.750,0,0\n"
    )
    previous = output.read_bytes()
    assert _run(tmp_path, *args).returncode != 0
    assert output.read_bytes() == previous
    assert source.read_bytes() == original


def test_copied_no_argument_legacy_presentation(tmp_path: Path) -> None:
    inputs = tmp_path / "folder"
    inputs.mkdir()
    source = inputs / "event.out"
    header = "Time          Sub-\n              catch\nIncs          ment      A\n"
    rows = [f"{index:<14}3.00      {5.0 if index == 0 else 2.0}\n" for index in range(45)]
    source.write_text("junk\n" * 470 + "Time increment (hours)= 1\n" + header + "".join(rows), encoding="utf-8")
    original = source.read_bytes()
    result = _run(tmp_path)
    assert result.returncode == 0, result.stderr
    output = tmp_path / "rainfall" / "event_Rainfall.csv"
    with output.open(newline="", encoding="utf-8") as stream:
        records = list(csv.reader(stream))
    assert records[0][0] == "Source File:"
    assert records[1] == ["Rows Extracted:", "475-519"]
    # Preserve the historical repeated "area" label rather than silently altering legacy CSVs.
    assert records[2] == ["Time Increment", "Time (hour)", "Sub-catchment area area", "Sub-area A"]
    assert len(records[3:]) == 46
    assert [float(row[-1]) for row in records[3:5]] == [0.0, 7.0]
    assert float(records[-1][-1]) == 0.0
    assert source.read_bytes() == original


def test_boundary_help_does_not_run_legacy_batch(tmp_path: Path) -> None:
    result = _run(tmp_path, "--boundary", "--help")
    assert result.returncode == 0, result.stderr
    assert "--exact-step-hours" in result.stdout
    assert not (tmp_path / "rainfall").exists()


def _presentation_source(tmp_path: Path, first_depth: str) -> Path:
    """Place a complete printed section inside the copied script's editable rows 475-519."""
    folder = tmp_path / "folder"
    folder.mkdir()
    source = folder / "storm.out"
    header = (
        "RORBWin Output File\nProgram version 6.52\nVector file : synthetic.catg\n"
        "Time increment (hours)= 0.125\nRainfall times: 2 5\n"
    )
    section = (
        "Rainfall, mm, in time inc. following time shown\n"
        "Time                    Sub-\n"
        "            Catch       Area\n"
        "Incs        ment        A       B\n\n"
        f"2           2.125       {first_depth}    1.25\n"
        "3           0.125       0.25    0.00\n"
        "4           3.375       1.25    5.50\n"
    )
    source.write_text(
        header + "\n" * 465 + section + "\n" * 41 + "Tot. 5.625 4.50 6.75\nRouting results:\n", encoding="utf-8"
    )
    return source


def test_same_report_has_distinct_presentation_and_boundary_clocks(tmp_path: Path) -> None:
    source = _presentation_source(tmp_path, "3.00")
    original = source.read_bytes()
    result = _run(tmp_path)
    assert result.returncode == 0, result.stderr
    presentation = tmp_path / "rainfall" / "storm_Rainfall.csv"
    with presentation.open(newline="", encoding="utf-8") as stream:
        records = list(csv.reader(stream))
    assert records[1] == ["Rows Extracted:", "476-478"]
    assert records[2] == ["Time Increment", "Time (hour)", "Catch ment", "Sub-area A", "Sub-area B"]
    # Only the presentation subareas combine the first two depths. Catchment values stay in place.
    assert [list(map(float, row)) for row in records[3:]] == [
        [2, 0.25, 2.125, 0, 0],
        [3, 0.375, 0.125, 3.25, 1.25],
        [4, 0.5, 3.375, 1.25, 5.50],
        [5, 0.625, 0, 0, 0],
    ]
    output = tmp_path / "boundary.csv"
    result = _run(tmp_path, "--boundary", str(source), str(output), "--kind", "gross", "--column", "Subarea_A_mm")
    assert result.returncode == 0, result.stderr
    assert output.read_text(encoding="utf-8") == (
        "Time_hours,Subarea_A_mm\n0.250,0\n0.375,3.00\n0.500,0.25\n0.625,1.25\n0.750,0\n"
    )
    assert source.read_bytes() == original


def test_malformed_presentation_zero_never_reaches_boundary(tmp_path: Path) -> None:
    source = _presentation_source(tmp_path, "****")
    original = source.read_bytes()
    result = _run(tmp_path)
    assert result.returncode == 0, result.stderr
    presentation = tmp_path / "rainfall" / "storm_Rainfall.csv"
    with presentation.open(newline="", encoding="utf-8") as stream:
        records = list(csv.reader(stream))
    assert [float(row[3]) for row in records[3:]] == [0, 0.25, 1.25, 0]
    assert [float(row[4]) for row in records[3:]] == [0, 1.25, 5.50, 0]
    output = tmp_path / "boundary.csv"
    result = _run(tmp_path, "--boundary", str(source), str(output), "--kind", "gross", "--column", "Subarea_A_mm")
    assert result.returncode == 2
    assert "structurally valid standard RORB report" in result.stderr
    assert not output.exists()
    assert source.read_bytes() == original
