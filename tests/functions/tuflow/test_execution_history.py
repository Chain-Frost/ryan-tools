"""Synthetic acceptance for the single-file TUFLOW continuation log.

No TUFLOW executable, external process inventory or model data is accessed.
"""

from __future__ import annotations

import csv
import subprocess
from dataclasses import dataclass
from pathlib import Path, PureWindowsPath

from ryan_library.functions.tuflow.command_plan import CommandPlan, PlannedRun
from ryan_library.functions.tuflow.execution_history import (
    COLUMNS,
    CsvExecutionLog,
    identify_runs,
)


@dataclass
class Observed:
    run: PlannedRun
    return_code: int | None
    pid: int | None = 123
    error: str | None = None


def test_history_uses_relative_windows_tcf_and_command_without_changing_execution_plan(tmp_path: Path) -> None:
    base = PureWindowsPath(r"Q:\26\RP26188 HD4 TO HD1 PIPELINE - UON\TUFLOW_HD14Pipeline")
    tcf = base / "runs" / "UON_04" / "_~s2~_~s1~_~e1~_~e2~_~e4~_~e3~_~e5~_~s4~.tcf"
    flags = (
        ("e3", "TP02"),
        ("e2", "00540m"),
        ("e1", "00.5p"),
        ("e4", "EnsembleILCL"),
        ("e5", "CCNear"),
        ("s1", "EXG"),
        ("s2", "M3W"),
        ("s4", "16M"),
    )
    model_args = tuple(arg for key, value in flags for arg in (f"-{key}", value))
    original_args = ("-b", *model_args, str(tcf))
    run = PlannedRun(
        index=1,
        source=base / "run_tuflow.py",
        line_start=1,
        line_end=1,
        tcf=tcf,
        working_directory=base,
        flag_pairs=flags,
        arguments=original_args,
        executable=r"C:\TUFLOW\tuflow-2026.3\TUFLOW_iSP_w64.exe",
    )
    plan = CommandPlan(base / "run_tuflow.py", (run,), (), 0, "commands")
    identity = identify_runs(plan, fallback_executable=Path("unused.exe"), base_directory=tmp_path)[1]
    expected_tcf = r"runs\UON_04\_~s2~_~s1~_~e1~_~e2~_~e4~_~e3~_~e5~_~s4~.tcf"
    assert identity.tcf == expected_tcf
    assert identity.arguments == subprocess.list2cmdline(["-b", *model_args, expected_tcf])
    assert str(tcf) not in identity.arguments
    assert identity.working_directory == str(base)
    assert run.arguments == original_args  # The actual subprocess command stays absolute.
    key = identity.key

    path = tmp_path / "run_tuflow_runs.csv"
    with CsvExecutionLog(path) as log:
        log.finish(identity, log.start(identity), Observed(run, 1, pid=2340))
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        fieldnames = reader.fieldnames
        assert fieldnames == list(COLUMNS)
        assert fieldnames is not None
        assert fieldnames.index("arguments") < fieldnames.index("tcf")
        rows = list(reader)
    assert [row["event"] for row in rows] == ["START", "FINISH"]
    assert rows[-1]["outcome"] == "FAILED"
    assert rows[-1]["return_code"] == "1"
    assert rows[-1]["pid"] == "2340"
    assert rows[-1]["arguments"] == identity.arguments
    assert rows[-1]["tcf"] == expected_tcf
    assert rows[-1]["run_key"] == key
    with CsvExecutionLog(path) as log:
        assert key not in log.successful_keys()
