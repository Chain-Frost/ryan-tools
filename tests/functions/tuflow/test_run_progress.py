"""Progress is advisory, bounded and specific to the current solver invocation."""

# pyright: reportPrivateUsage=false
# OS-handle guarantees require exercising the private sharing adapter directly.

from __future__ import annotations

import os
import re
import subprocess
import sys
from collections.abc import Callable
from datetime import datetime
from pathlib import Path

import pytest
from ryan_tuflow.functions.tuflow import run_progress as progress

_LAUNCH = datetime(2024, 12, 3, 19, 22, 25).timestamp()
_HEADER = "Simulation Started: 2024-Dec-03 19:22\n"


def _write(path: Path, text: str, *, modified: float = _LAUNCH + 1) -> None:
    path.write_text(text, encoding="utf-8")
    os.utime(path, (modified, modified))


def test_import_does_not_import_pytuflow() -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; from ryan_library.functions.tuflow import run_progress; assert 'pytuflow' not in sys.modules",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("relative", "start", "end"),
    [
        ("tutorials/Module_01/runs/log/M01_5m_001.tlf", 0, 3),
        ("tutorials/Module_07/runs/log/M07_5m_001.tlf", 0, 3),
        ("TUFLOW_Example_Model_Dataset/log/EG06_004.tlf", 1, 3),
    ],
)
def test_real_fixture_replay(
    tmp_path: Path, relative: str, start: float, end: float, project_test_data: Callable[[str], Path]
) -> None:
    original = project_test_data(f"tuflow/{relative}")
    path = tmp_path / original.name
    text = re.sub(r"Simulation Started:[^\n]*\n", _HEADER, original.read_text(encoding="utf-8"), count=1)
    _write(path, text)
    companion = original.with_suffix(".hpc.tlf")
    if companion.is_file():
        _write(path.with_suffix(".hpc.tlf"), companion.read_text(encoding="utf-8"))
    result = progress.LogProgressReader(path, started_at=_LAUNCH).poll()
    assert result.state == "live"
    assert result.start_hours == start
    assert result.end_hours == end
    assert result.model_hours == end


@pytest.mark.parametrize(
    ("relative", "timestep", "mass_error"),
    [
        ("tutorials/Module_01/runs/log/M01_5m_001.tlf", 0.674, 0.0),
        ("tutorials/Module_07/runs/log/M07_5m_001.tlf", 0.682, 0.0),
        ("tutorials/Module_11/runs/log/M11_5m_001.tlf", 0.845, -0.25),
        ("tutorials/Module_11/runs/log/M11_5m_002.tlf", 0.845, -0.20),
    ],
)
def test_real_fixture_final_telemetry(
    tmp_path: Path, relative: str, timestep: float, mass_error: float, project_test_data: Callable[[str], Path]
) -> None:
    original = project_test_data(f"tuflow/{relative}")
    path = tmp_path / original.name
    text = re.sub(r"Simulation Started:[^\n]*\n", _HEADER, original.read_text(encoding="utf-8"), count=1)
    _write(path, text)
    _write(path.with_suffix(".hpc.tlf"), original.with_suffix(".hpc.tlf").read_text(encoding="utf-8"))
    result = progress.LogProgressReader(path, started_at=_LAUNCH).poll()
    assert result.phase == "writing_results"
    assert result.timestep_seconds == pytest.approx(timestep)
    assert result.final_mass_error_percent == pytest.approx(mass_error)


def test_real_fixture_phase_transitions_precede_final_mass_error(
    tmp_path: Path, project_test_data: Callable[[str], Path]
) -> None:
    original = project_test_data("tuflow/tutorials/Module_11/runs/log/M11_5m_001.tlf")
    text = re.sub(r"Simulation Started:[^\n]*\n", _HEADER, original.read_text(encoding="utf-8"), count=1)
    path = tmp_path / original.name
    first_sim = text.index("\nSIM:") + 1
    _write(path, text[:first_sim])
    reader = progress.LogProgressReader(path, started_at=_LAUNCH)
    assert reader.poll().phase == "initialising"
    first_sim_end = text.index("\n", first_sim) + 1
    _write(path, text[:first_sim_end], modified=_LAUNCH + 2)
    solving = reader.poll()
    assert solving.phase == "solving"
    assert solving.final_mass_error_percent is None
    final_marker = text.index("Finished HPC Solution.")
    final_marker_end = text.index("\n", final_marker) + 1
    _write(path, text[:final_marker_end], modified=_LAUNCH + 3)
    writing = reader.poll()
    assert writing.phase == "writing_results"
    assert writing.final_mass_error_percent is None
    _write(path, text, modified=_LAUNCH + 4)
    assert reader.poll().final_mass_error_percent == -0.25


@pytest.mark.skipif(sys.platform != "win32", reason="Requires native Windows handle sharing")
def test_windows_reader_allows_long_lived_and_reopened_writer(tmp_path: Path) -> None:
    path = tmp_path / "run.tlf"
    path.write_bytes(b"old\n")
    with path.open("ab", buffering=0) as writer:
        with progress._open_shared_binary(path) as reader:
            assert not os.get_inheritable(reader.fileno())
            writer.write(b"appended\n")
            assert reader.read() == b"old\nappended\n"
    with progress._open_shared_binary(path) as reader:
        with path.open("ab", buffering=0) as writer:
            writer.write(b"reopened\n")
        assert reader.read() == b"old\nappended\nreopened\n"


@pytest.mark.skipif(sys.platform != "win32", reason="Requires native Windows handle sharing")
def test_windows_reader_allows_source_rename_and_replacement_after_close(tmp_path: Path) -> None:
    path = tmp_path / "run.tlf"
    rotated = tmp_path / "rotated.tlf"
    replacement = tmp_path / "replacement.tlf"
    path.write_bytes(b"old\n")
    replacement.write_bytes(b"replacement\n")
    with progress._open_shared_binary(path) as reader:
        assert not os.get_inheritable(reader.fileno())
        # Delete sharing allows the open source to be renamed. Legacy Windows
        # MoveFileExW cannot replace an open destination, even with all share
        # flags, so place the replacement at the now-vacant original name.
        path.rename(rotated)
        replacement.replace(path)
        assert reader.read() == b"old\n"
    assert path.read_bytes() == b"replacement\n"
    assert rotated.read_bytes() == b"old\n"
    with progress._open_shared_binary(path) as reader:
        assert reader.read() == b"replacement\n"
    # A completed sample leaves no retained handle to obstruct replacement.
    rotated.replace(path)
    assert path.read_bytes() == b"old\n"
