"""Exercise the folder-driven TUFLOW review file collector."""

import subprocess
import sys
from pathlib import Path

SCRIPT = (
    Path(__file__).absolute().parents[3]
    / "ryan-scripts/TUFLOW-python/model_management/collect_result_and_check_files.py"
)


def test_collects_matching_files_without_clobbering_duplicate_basenames(tmp_path: Path) -> None:
    inputs = {
        "early/run.TLF": b"first run",
        "late/run.TLF": b"second run",
        "late/run.HPC.TLF": b"excluded HPC log",
        "late/event_d_max.FLT": b"depth grid",
        "late/event_d_max.HDR": b"depth header",
        "late/event_po_check_P.gpkg": b"check points",
    }
    for relative, content in inputs.items():
        path = tmp_path / relative
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(content)

    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        cwd=tmp_path,
        input="\n\n",
        text=True,
        capture_output=True,
        timeout=15,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    output = tmp_path / "TFfiles_ext_tmp"
    first_log = output / "Logfiles" / "run.TLF"
    second_log = output / "Logfiles" / "run_1.TLF"
    assert set((output / "Logfiles").iterdir()) == {first_log, second_log}
    assert first_log.read_bytes() == inputs["early/run.TLF"]
    assert second_log.read_bytes() == inputs["late/run.TLF"]
    assert (output / "TIF_d" / "event_d_max.FLT").read_bytes() == inputs["late/event_d_max.FLT"]
    assert (output / "TIF_d" / "event_d_max.HDR").read_bytes() == inputs["late/event_d_max.HDR"]
    assert (output / "checkFiles" / "event_po_check_P.gpkg").read_bytes() == inputs["late/event_po_check_P.gpkg"]
    assert (output / "FilesList_LogFiles.txt").read_text(encoding="utf-8").splitlines() == [
        "Source\tDestination",
        f"{tmp_path / 'early/run.TLF'}\t{first_log}",
        f"{tmp_path / 'late/run.TLF'}\t{second_log}",
    ]
    assert {relative: (tmp_path / relative).read_bytes() for relative in inputs} == inputs


def test_refuses_to_merge_with_an_existing_collection(tmp_path: Path) -> None:
    output = tmp_path / "TFfiles_ext_tmp"
    output.mkdir()
    previous = output / "FilesList_LogFiles.txt"
    previous.write_bytes(b"previous review")
    (tmp_path / "run.tlf").write_bytes(b"new run")

    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        cwd=tmp_path,
        input="\n\n",
        text=True,
        capture_output=True,
        timeout=15,
        check=False,
    )

    assert result.returncode == 1
    assert "exists, exiting" in result.stdout
    assert list(output.iterdir()) == [previous]
    assert previous.read_bytes() == b"previous review"
