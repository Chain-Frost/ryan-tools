"""Combination wrappers share read-only discovery and quiet JSON reporting."""

import json
import runpy
import sys
from datetime import datetime, tzinfo
from pathlib import Path

import pytest

from ryan_library.functions import excel_export
from ryan_library.functions.tuflow import combination_wrapper

ROOT = Path(__file__).absolute().parents[3] / "ryan-scripts" / "TUFLOW-python"
PO_SCRIPT = "po_and_timeseries/combine_po_results.py"


class _FixedDateTime(datetime):
    @classmethod
    def now(cls, tz: tzinfo | None = None) -> datetime:
        return cls(2024, 1, 2, 3, 4, tzinfo=tz)


def run_cli(script: str, args: list[str], monkeypatch: pytest.MonkeyPatch) -> int:
    wrapper = ROOT / script
    monkeypatch.setattr(sys, "argv", [str(wrapper), *args])
    with pytest.raises(SystemExit) as raised:
        runpy.run_path(str(wrapper), run_name="__main__")
    assert isinstance(raised.value.code, int)
    return raised.value.code


@pytest.mark.parametrize(
    ("wrapper", "suffix"),
    [
        (PO_SCRIPT, "_PO.csv"),
        ("po_and_timeseries/combine_pomm_results.py", "_POMM.csv"),
        ("culvert_results/combine_culvert_maximums.py", "_1d_Nmx.csv"),
        ("culvert_results/combine_culvert_timeseries.py", "_1d_Q.csv"),
    ],
)
def test_dry_run_uses_discovery_without_writes(
    wrapper: str,
    suffix: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    root = tmp_path / "model"
    inputs = root / "inputs"
    inputs.mkdir(parents=True)
    (inputs / f"run{suffix}").write_text("Unparseable result table", encoding="utf-8")
    (inputs / "unrelated.txt").write_text("Unrelated", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    args = [
        "--working-directory",
        "model",
        "--paths-to-process",
        "inputs",
        "--log-file",
        "new-dir/work.log",
        "--dry-run",
        "--json",
    ]
    assert run_cli(wrapper, args, monkeypatch) == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["status"] == "preview"
    assert summary["discovered"] == 1
    assert summary["completed"] == 0
    assert summary["outputs"] == []
    assert summary["config"]["input_roots"] == [str(inputs)]
    assert not (root / "new-dir").exists()
    assert list(root.iterdir()) == [inputs]
    assert Path.cwd() == tmp_path


def test_json_reports_published_paths_and_rejects_existing_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "demo_PO.csv").write_text(
        "demo,Location,Flow\nmodel.tcf,Time,Loc1\ndemo_PO.csv,0,0\n,1,2\n", encoding="utf-8"
    )
    monkeypatch.setattr(excel_export, "datetime", _FixedDateTime)
    args = ["--working-directory", str(tmp_path), "--json", "--console-log-level", "INFO"]
    original_directory = Path.cwd()
    assert run_cli(PO_SCRIPT, args, monkeypatch) == 0
    captured = capsys.readouterr()
    summary = json.loads(captured.out)
    assert summary["status"] == "exported"
    assert summary["discovered"] == summary["completed"] == summary["succeeded"] == 1
    assert summary["failed"] == 0
    assert list(tmp_path.glob("*combined_PO.xlsx")) == [Path(summary["outputs"][0])]
    assert Path.cwd() == original_directory

    assert run_cli(PO_SCRIPT, args, monkeypatch) == 1
    summary = json.loads(capsys.readouterr().out)
    assert summary["status"] == "failed"
    assert summary["outputs"] == []
    assert list(tmp_path.glob("*combined_PO.xlsx"))


def test_json_preview_keeps_discovery_messages_off_stdout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def noisy_discovery(*_args: object) -> list[Path]:
        print("Existing console sink: found a matching file")
        return [tmp_path / "run_PO.csv"]

    monkeypatch.setattr(combination_wrapper, "collect_files", noisy_discovery)
    assert run_cli(PO_SCRIPT, ["--working-directory", str(tmp_path), "--dry-run", "--json"], monkeypatch) == 0
    captured = capsys.readouterr()
    assert json.loads(captured.out)["discovered"] == 1
    assert "Existing console sink" in captured.err
