"""TUFLOW timeseries check previews share discovery with real runs."""

import json
import runpy
import sys
from pathlib import Path

import pytest

WRAPPERS = Path(__file__).absolute().parents[3] / "ryan-scripts/TUFLOW-python/po_and_timeseries"


@pytest.mark.parametrize(
    ("wrapper", "arguments", "expected"),
    [
        ("check_po_timeseries_peaks.py", [], 1),
        ("check_timeseries_stability.py", [], 2),
        ("check_timeseries_stability.py", ["--result-types", "Q"], 1),
    ],
)
def test_header_only_preview_creates_no_reports(
    wrapper: str,
    arguments: list[str],
    expected: int,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    inputs = tmp_path / "input"
    inputs.mkdir()
    for name in ("run_PO.csv", "run_1d_Q.csv", "unrelated.txt"):
        (inputs / name).write_text("Invalid CSV input", encoding="utf-8")
    source = WRAPPERS / wrapper
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        sys,
        "argv",
        [str(source), "--working-directory", ".", "--paths-to-process", "input", "--dry-run", "--json", *arguments],
    )
    with pytest.raises(SystemExit) as raised:
        runpy.run_path(str(source), run_name="__main__")
    assert raised.value.code == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["status"] == "preview"
    assert summary["discovered"] == expected
    assert summary["completed"] == 0
    assert summary["outputs"] == []
    assert list(tmp_path.iterdir()) == [inputs]


@pytest.mark.parametrize("wrapper", ["check_po_timeseries_peaks.py", "check_timeseries_stability.py"])
@pytest.mark.parametrize("missing", [False, True])
def test_json_analysis_matches_preview_and_reports_published_workbook(
    missing: bool,
    wrapper: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (tmp_path / "run_PO.csv").write_text(
        "run,Location,Flow\nmodel.tcf,Time,Loc1\nrun_PO.csv,0,0\n,1,1\n,2,2\n,3,3\n,4,4\n,5,5\n",
        encoding="utf-8",
    )
    monkeypatch.setattr("os.cpu_count", lambda: 2)
    source = WRAPPERS / wrapper
    args = [str(source), "--working-directory", str(tmp_path), "--console-log-level", "INFO", "--json"]
    if missing:
        args.extend(["--required-po-locations", "Absent"])
    monkeypatch.setattr(sys, "argv", [*args, "--dry-run"])
    with pytest.raises(SystemExit) as raised:
        runpy.run_path(str(source), run_name="__main__")
    assert raised.value.code == 0
    preview = json.loads(capsys.readouterr().out)
    monkeypatch.setattr(sys, "argv", args)
    with pytest.raises(SystemExit) as raised:
        runpy.run_path(str(source), run_name="__main__")
    assert raised.value.code == int(missing)
    captured = capsys.readouterr()
    analysis = json.loads(captured.out)
    assert analysis["discovered"] == preview["discovered"] == 1
    assert analysis["status"] == ("failed" if missing else "exported")
    assert analysis["completed"] == 1
    assert analysis["failed"] == int(missing)
    assert analysis["config"]["input_roots"] == [str(tmp_path)]
    if missing:
        assert analysis["failed_inputs"][0]["path"] == str(tmp_path / "run_PO.csv")
        assert analysis["outputs"]
    assert "Processing" in captured.err
    assert [Path(path) for path in analysis["outputs"]] == list(tmp_path.glob("*.xlsx"))


def test_qa_directories_distinguish_unset_and_empty_overrides(tmp_path: Path) -> None:
    from ryan_library.functions.tuflow.report_cli import qa_directories

    configured = [Path("configured")]
    assert qa_directories(tmp_path, [], None) == (tmp_path, [tmp_path])
    assert qa_directories(tmp_path, configured, None) == (tmp_path, [tmp_path / "configured"])
    assert qa_directories(tmp_path, configured, []) == (tmp_path, [])
    assert qa_directories(tmp_path, configured, [Path("cli"), tmp_path]) == (tmp_path, [tmp_path / "cli", tmp_path])
    assert configured == [Path("configured")]
