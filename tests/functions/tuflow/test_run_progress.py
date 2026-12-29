"""Progress is advisory, bounded and specific to the current solver invocation."""

# pyright: reportPrivateUsage=false
# OS-handle guarantees require exercising the private sharing adapter directly.

from __future__ import annotations

import ctypes
import os
import re
import subprocess
import sys
from collections.abc import Callable
from datetime import datetime
from io import FileIO
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import cast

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


def test_real_pytuflow_resolves_dots_and_out_of_order_placeholders(tmp_path: Path) -> None:
    pytest.importorskip("pytuflow")
    path = tmp_path / "model_~s2~_~s1~_~e1~_001.tcf"
    path.write_text("Log Folder == log\\<<~s1~>>\nStart Time == -1\nEnd Time == 3\n", encoding="utf-8")
    supplied = {"e1": "01.0p", "s1": "EXG", "s2": "5m"}
    result = progress.RunProgressResolver().resolve(path, supplied)
    assert result.tlf_path == tmp_path / "log" / "EXG" / "model_5m_EXG_01.0p_001.tlf", result.detail
    assert result.start_hours == -1
    assert result.end_hours == 3
    assert list(supplied) == ["e1", "s1", "s2"]
    assert result.tlf_path is not None
    assert not result.tlf_path.exists()


def test_real_pytuflow_handles_conditional_log_folder_and_simple_alias(tmp_path: Path) -> None:
    pytest.importorskip("pytuflow")
    path = tmp_path / "model_~s~_001.tcf"
    path.write_text(
        "If Scenario == EXG\nLog Folder == logs_exg\nEnd Time == 5\n"
        "Else\nLog Folder == logs_dev\nEnd Time == 8\nEnd If\n",
        encoding="utf-8",
    )
    resolver = progress.RunProgressResolver()
    existing = resolver.resolve(path, {"s1": "EXG"})
    developed = resolver.resolve(path, {"s1": "DEV"})
    assert existing.tlf_path == tmp_path / "logs_exg" / "model_EXG_001.tlf", existing.detail
    assert existing.end_hours == 5
    assert developed.tlf_path == tmp_path / "logs_dev" / "model_DEV_001.tlf", developed.detail
    assert developed.end_hours == 8


@pytest.mark.parametrize("selection", ["none", "generic", "machine", "both"])
def test_real_pytuflow_resolves_override_log_folder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, selection: str
) -> None:
    pytest.importorskip("pytuflow")
    monkeypatch.setattr("platform.node", lambda: "test-node")
    path = tmp_path / "model_~e1~_001.tcf"
    path.write_text(
        "Set Variable OutputBase == base\nLog Folder == <<OutputBase>>/logs\nStart Time == 0\nEnd Time == 1\n",
        encoding="utf-8",
    )
    for kind, name in (
        ("generic", "_TUFLOW_Override.tcf"),
        ("machine", "_TUFLOW_Override_test-node.tcf"),
    ):
        if selection in (kind, "both"):
            (tmp_path / name).write_text(
                f"Set Variable OutputBase == {tmp_path / kind}\nLog Folder == <<OutputBase>>/logs\n",
                encoding="utf-8",
            )
    result = progress.RunProgressResolver().resolve(path, {"e1": "01.0p"})
    effective = "machine" if selection == "both" else "base" if selection == "none" else selection
    assert result.tlf_path == tmp_path / effective / "logs" / "model_01.0p_001.tlf", result.detail
    assert result.start_hours == 0
    assert result.end_hours == 1
    assert not result.detail


def test_real_pytuflow_mixed_aliases_and_repeated_slot(tmp_path: Path) -> None:
    pytest.importorskip("pytuflow")
    path = tmp_path / "model_~e~_~e1~_~s~_~s1~.tcf"
    path.write_text("Log Folder == log\n", encoding="utf-8")
    result = progress.RunProgressResolver().resolve(path, {"e1": "01.0p", "s1": "EXG"})
    assert result.tlf_path == tmp_path / "log" / "model_01.0p_01.0p_EXG_EXG.tlf", result.detail


def test_real_pytuflow_complex_unordered_context_keeps_full_tlf_name(tmp_path: Path) -> None:
    pytest.importorskip("pytuflow")
    path = tmp_path / "UON_04_~s2~_~s1~_~e1~_~e2~_~e4~_~e3~_~e5~_~s4~.tcf"
    path.write_text("Log Folder == logs\nStart Time == 0\nEnd Time == 48\n", encoding="utf-8")
    supplied = {
        "e3": "TP01",
        "e2": "00540m",
        "e1": "01.0p",
        "e4": "EnsembleILCL",
        "e5": "CCNear",
        "s1": "EXG",
        "s2": "M3W",
        "s4": "16M",
    }
    before = supplied.copy()
    result = progress.RunProgressResolver().resolve(path, supplied)
    name = "UON_04_M3W_EXG_01.0p_00540m_EnsembleILCL_TP01_CCNear_16M.tlf"
    assert result.tlf_path == tmp_path / "logs" / name, result.detail
    assert result.start_hours == 0
    assert result.end_hours == 48
    assert supplied == before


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


@pytest.mark.parametrize("failure", ["", "transfer", "file_object"])
def test_windows_open_flags_and_handle_ownership(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str) -> None:
    path = tmp_path / "run.tlf"
    path.write_bytes(b"sample\n")
    descriptor = os.open(path, os.O_RDONLY)
    create_calls: list[tuple[object, ...]] = []
    closed_handles: list[int] = []
    transfer_flags: list[int] = []

    class Function:
        argtypes: object = None
        restype: object = None

        def __init__(self, *, close: bool = False) -> None:
            self.close = close

        def __call__(self, *args: object) -> int:
            if self.close:
                closed_handles.append(cast(int, args[0]))
                os.close(cast(int, args[0]))
                return 1
            create_calls.append(args)
            return descriptor

    def load_kernel(_name: str, *, use_last_error: bool) -> SimpleNamespace:
        assert use_last_error
        return SimpleNamespace(CreateFileW=Function(), CloseHandle=Function(close=True))

    def transfer(handle: int, flags: int) -> int:
        assert handle == descriptor
        transfer_flags.append(flags)
        if failure == "transfer":
            message = "Descriptor transfer failed"
            raise OSError(message)
        return descriptor

    def bad_file(*_args: object, **_kwargs: object) -> FileIO:
        message = "File object failed"
        raise OSError(message)

    module = ModuleType("msvcrt")
    monkeypatch.setattr(module, "open_osfhandle", transfer, raising=False)
    monkeypatch.setitem(sys.modules, "msvcrt", module)
    monkeypatch.setattr(ctypes, "WinDLL", load_kernel, raising=False)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setattr(os, "O_BINARY", 0x8000, raising=False)
    monkeypatch.setattr(os, "O_NOINHERIT", 0x0080, raising=False)
    if failure == "file_object":
        monkeypatch.setattr(progress, "FileIO", bad_file)
    if failure:
        with pytest.raises(OSError):
            progress._open_shared_binary(path)
    else:
        with progress._open_shared_binary(path) as reader:
            assert reader.read() == b"sample\n"
    assert create_calls[0][1:3] == (0x80000000, 0x7)
    assert transfer_flags == [os.O_RDONLY | 0x8000 | 0x0080]
    assert closed_handles == ([descriptor] if failure == "transfer" else [])
    with pytest.raises(OSError):
        os.fstat(descriptor)
