"""Disposable regression fixtures for the repository-only RORB peaks script."""

from __future__ import annotations

import csv
import os
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).absolute().parents[2]
SOURCE = ROOT / "ryan-scripts" / "RORB-python" / "rorb-peaks_v2.py"


def _copy_script(tmp_path: Path) -> Path:
    root = tmp_path / "RORB scripts"
    root.mkdir()
    copied = root / SOURCE.name
    shutil.copy2(SOURCE, copied)
    return copied


def _run(script: Path, cwd: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(script), *args],
        cwd=cwd,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )


def test_import_does_not_scan_change_cwd_or_overwrite_existing_report(tmp_path: Path) -> None:
    script = _copy_script(tmp_path)
    (script.parent / "model.out").write_text("incomplete RORB content", encoding="latin1")
    report = script.parent / "processed_output.csv"
    report.write_bytes(b"existing output should be unchanged")
    elsewhere = tmp_path / "unrelated directory"
    elsewhere.mkdir()
    code = (
        "import os, runpy, sys; "
        "original = os.getcwd(); "
        "runpy.run_path(sys.argv.pop(), run_name='rorb_import_only'); "
        "assert os.getcwd() == original"
    )
    result = subprocess.run(
        [sys.executable, "-c", code, str(script)],
        cwd=elsewhere,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
        env=os.environ.copy(),
    )
    assert result.returncode == 0, result.stderr
    assert report.read_bytes() == b"existing output should be unchanged"
    assert "Processing Summary" not in result.stdout


def test_main_with_no_out_files_preserves_original_error(tmp_path: Path) -> None:
    script = _copy_script(tmp_path)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    result = _run(script, elsewhere)
    assert result.returncode != 0
    assert "No .out files found in the directory and its subdirectories." in result.stderr
    assert not (script.parent / "processed_output.csv").exists()
    assert not (elsewhere / "processed_output.csv").exists()


def test_main_writes_upper_median_tpat_beside_script_without_chdir(tmp_path: Path) -> None:
    script = _copy_script(tmp_path)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    nested = script.parent / "nested outputs"
    nested.mkdir()
    fixture = nested / "River_A_001.out"
    payload = (
        "Parameters:  kc = 1.5      m = 0.7\n"
        "Initial loss (mm)    10.0    2.0\n"
        "Run        Duration             AEP        TPat        Peak_Flow\n"
        "run1        60m        01.0p        TP01        1.0\n"
        "run2        60m        01.0p        TP02        3.0\n"
        "run3        60m        01.0p        TP03        4.0\n"
        "run4        60m        01.0p        TP04        6.0\n"
    )
    fixture.write_bytes(payload.encode("latin1"))
    (nested / "no-median.out").write_bytes(b"no valid rows")

    result = _run(script, elsewhere)
    assert result.returncode == 0, result.stderr
    assert "Total files processed: 1" in result.stdout
    assert "Total files skipped: 1" in result.stdout
    assert "upper-middle run" in result.stdout
    assert "For ten runs this is the sixth value." in result.stdout
    report = script.parent / "processed_output.csv"
    assert report.is_file()
    with report.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert len(rows) == 1
    row = rows[0]
    assert row["Filename"] == fixture.name
    assert row["Relative_Path"] == "nested outputs"
    assert row["Duration"] == "60m"
    assert row["AEP"] == "01.0p"
    assert float(row["Median_Peak_Flow"]) == 4.0
    assert row["Median_TPat_Peak_Flow"] == "TP03"
    assert float(row["kc"]) == 1.5
    assert float(row["m"]) == 0.7
    assert float(row["Initial_loss_mm"]) == 10.0
    assert float(row["Cont_loss_mm_per_h"]) == 2.0
    assert row["r0"] == "River"
    assert row["r1"] == "A"
    result = _run(script, elsewhere, "--median-rank", "lower_middle")
    assert result.returncode == 0, result.stderr
    assert "fifth value" in result.stdout
    with report.open(encoding="utf-8") as stream:
        lower = next(csv.DictReader(stream))
    assert (float(lower["Median_Peak_Flow"]), lower["Median_TPat_Peak_Flow"]) == (3.0, "TP02")
    previous = report.read_bytes()
    assert _run(script, elsewhere, "--median-rank", "midpoint").returncode == 2
    assert report.read_bytes() == previous
    assert fixture.read_bytes() == payload.encode("latin1")
    assert not (elsewhere / "processed_output.csv").exists()


def test_batch_report_preserves_printed_groups_sites_ties_and_missing_parameters(tmp_path: Path) -> None:
    script = _copy_script(tmp_path)
    fixture = script.parent / "Upper River_batch.out"
    lines = [
        " RORBWin Batch Run Summary",
        " Program version 6.45",
        " Peak  Description",
        " 01  Calculated hydrograph: Café",
        " 02  Calculated hydrograph:",
        "",
        " Run        Duration             AEP   TPat  Peak0001  Peak0002",
    ]
    for run, aep in enumerate(("01.0%", "0.5EY"), start=1):
        for pattern in range(1, 11):
            # The upper middle position is the second of two tied peaks at site 1.
            first = 5 if pattern == 6 else pattern
            lines.append(f" {run}  60 minute  {aep}  {pattern:02}  {first}.00  {11 - pattern}.00")
    lines.append("Elapsed Run Time (hh:mm:ss) = 00:00:01")
    payload = "\r\n".join(lines).encode("latin1")
    fixture.write_bytes(payload)

    result = _run(script, tmp_path)
    assert result.returncode == 0, result.stderr
    report = (script.parent / "processed_output.csv").read_text(encoding="utf-8")
    assert report == (
        "Filename,Relative_Path,Duration,AEP,Median_Peak0001,Median_TPat_Peak0001,"
        "Median_Peak0002,Median_TPat_Peak0002,r0,r1,r2\n"
        "Upper River_batch.out,.,60 minute,0.5EY,5.0,06,6.0,05,Upper,River,batch\n"
        "Upper River_batch.out,.,60 minute,01.0%,5.0,06,6.0,05,Upper,River,batch\n"
    )
    assert fixture.read_bytes() == payload


def test_original_652_batch_keeps_native_loss_layout_and_upper_median_values(tmp_path: Path) -> None:
    script = _copy_script(tmp_path)
    source = ROOT / "tests" / "test_data" / "RORB" / "12hr-areal-example" / "Fig6_7_batch.out"
    shutil.copyfile(source, script.parent / source.name)
    result = _run(script, tmp_path)
    assert result.returncode == 0, result.stderr
    with (script.parent / "processed_output.csv").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    # IL/CL are printed on their own row in native summaries. The script only
    # reports loss values printed on the same line as the initial-loss label.
    assert list(rows[0]) == [
        "Filename",
        "Relative_Path",
        "Duration",
        "AEP",
        "Median_Peak0001",
        "Median_TPat_Peak0001",
        "kc",
        "m",
        "r0",
        "r1",
        "r2",
    ]
    assert {(r["Duration"], r["kc"], r["m"]) for r in rows} == {("12 hour", "10.0", "0.8")}
    assert [(r["AEP"], r["Median_Peak0001"], r["Median_TPat_Peak0001"]) for r in rows] == [
        ("0.2EY", "121.721", "5"),
        ("0.5EY", "73.1372", "5"),
        ("1%", "324.205", "4"),
        ("10%", "161.599", "5"),
        ("2%", "272.76", "4"),
        ("20%", "117.82", "5"),
        ("5%", "206.913", "4"),
        ("50%", "57.6887", "5"),
    ]


def test_invalid_batch_never_exports_a_partial_median(tmp_path: Path) -> None:
    script = _copy_script(tmp_path)
    fixture = script.parent / "Broken_batch.out"
    fixture.write_text(
        " RORBWin Batch Run Summary\n"
        " Program version 6.52\n"
        " Peak  Description\n"
        " 01  Calculated hydrograph: River\n\n"
        " Run        Duration             AEP   TPat  Peak0001\n"
        " 1  12 hour  1%  1  12.3\n"
        " 1  12 hour  1%  2  INVALID\n"
        " Elapsed Run Time (hh:mm:ss) = 00:00:01\n",
        encoding="latin1",
    )
    report = script.parent / "processed_output.csv"
    report.write_bytes(b"previous summary")
    result = _run(script, tmp_path)
    assert result.returncode != 0
    assert fixture.name in result.stderr
    assert "run_record" in result.stderr
    assert "No valid data was processed" in result.stderr
    assert report.read_bytes() == b"previous summary"


def test_bom_batch_uses_validated_fortran_numbers_and_inline_losses(tmp_path: Path) -> None:
    script = _copy_script(tmp_path)
    (script.parent / "compact.out").write_text(
        " RORBWin Batch Run Summary\n"
        " Parameters:  kc = 1.23D1  m = 7d-1\n"
        " Initial loss (mm)    10.0    2.0\n"
        " Peak  Description\n"
        " 01  Calculated hydrograph: River\n"
        " 02  Calculated hydrograph: Creek\n\n"
        " Run Duration AEP TPat Peak0001 Peak0002\n"
        " 1 12 hour 1% 01 1.25D+2 5\n"
        " Elapsed Run Time (hh:mm:ss) = 00:00:01\n",
        encoding="utf-8-sig",
    )
    result = _run(script, tmp_path)
    assert result.returncode == 0, result.stderr
    with (script.parent / "processed_output.csv").open(encoding="utf-8", newline="") as stream:
        (row,) = csv.DictReader(stream)
    assert float(row["Median_Peak0001"]) == 125.0
    assert row["Median_Peak0002"] == "5"
    assert row["Median_TPat_Peak0001"] == "01"
    assert (row["kc"], row["m"]) == ("12.3", "0.7")
    assert (row["Initial_loss_mm"], row["Cont_loss_mm_per_h"]) == ("10.0", "2.0")


def test_pandas_only_copy_warns_before_legacy_batch_parsing(tmp_path: Path) -> None:
    script = _copy_script(tmp_path)
    (script.parent / "old.out").write_text(
        " RORBWin Batch Run Summary\n Run        Duration             AEP   TPat  Peak0001\n 1  12 hour  1%  1  3.5\n",
        encoding="latin1",
    )
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import runpy, sys; sys.modules['pyrorb'] = None; runpy.run_path(sys.argv.pop(), run_name='__main__')",
            str(script),
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert "unvalidated legacy parsing" in result.stderr
    assert "old.out,.,12 hour,1%,3.5,1,old" in (script.parent / "processed_output.csv").read_text(encoding="utf-8")


def test_independent_peak_and_critical_duration_per_site(tmp_path: Path) -> None:
    script = _copy_script(tmp_path)
    rows = ["Run        Duration             AEP        TPat        Peak_A        Peak_B"]
    for duration, values in [(60, [0, 1, 2, 3, 4, 8, 9, 10, 11, 32]), (120, [5] * 10)]:
        for i, peak in enumerate(values, 1):
            rows.append(f"run{i}        {duration}m        01.0p        TP{i:02}        {peak}        {180 - duration}")
    (script.parent / "study.out").write_text("\n".join(rows), encoding="latin1")
    report = script.parent / "processed_output.csv"
    for rule, ranking, expected in [("nearest_lower", "representative", "120m"), ("none", "statistic", "60m")]:
        run = _run(script, tmp_path, "--statistic", "median", "--representative", rule, "--critical-ranking", ranking)
        assert run.returncode == 0, run.stderr
        with report.open(encoding="utf-8") as stream:
            records = {item["Duration"]: item for item in csv.DictReader(stream)}
        assert float(records["60m"]["Calculated_Peak_A"]) == 6
        assert records["60m"]["TPat_Peak_A"] == ("" if rule == "none" else "TP05")
        assert [d for d, r in records.items() if r["Critical_Peak_A"] == "True"] == [expected]
        assert records["60m"]["Critical_Peak_B"] == "True"
    previous = report.read_bytes()
    invalid = _run(script, tmp_path, "--representative", "none", "--critical-ranking", "representative")
    assert invalid.returncode != 0
    assert report.read_bytes() == previous
