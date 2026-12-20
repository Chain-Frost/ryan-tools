"""Agent and copied-wrapper contracts with no solver, GPU or proprietary inputs."""

from __future__ import annotations

import json
import os
import runpy
import subprocess
import sys
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from ryan_library.cli import tuflow_runner as cli
from ryan_library.functions.tuflow.command_plan import CommandPlan, PlannedRun
from ryan_library.orchestrators.tuflow import simulation_workflow as workflow
from ryan_library.orchestrators.tuflow.simulation_runner import BatchOutcome, RunnerSettings, RunOutcome

ROOT = Path(__file__).absolute().parents[2]
SCRIPTS = ROOT / "ryan-scripts/TUFLOW-python"
SCRIPT = SCRIPTS / "model_management/run_tuflow_simulations.py"


def _command(work: Path, *flags: str) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join([str(ROOT), str(SCRIPTS)])
    return subprocess.run(
        [sys.executable, "-m", "model_management.run_tuflow_simulations", "--json", *flags],
        cwd=work,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )


def _report(result: subprocess.CompletedProcess[str], code: int) -> dict[str, Any]:
    assert result.returncode == code, result.stderr
    assert len(result.stdout.splitlines()) == 1
    assert "\033" not in result.stdout
    data: dict[str, Any] = json.loads(result.stdout)
    assert data["schema_version"] == 1
    assert data["exit_code"] == code
    return data


def test_cli_uses_a_clean_read_only_plan_with_explicit_order_and_no_script_edits(tmp_path: Path) -> None:
    before = SCRIPT.read_bytes()
    defaults = runpy.run_path(str(SCRIPT))
    assert defaults["RUN_VARIABLES_RAW"] is defaults["TCF"] is defaults["INPUT_FILES"] is None
    report = _report(
        _command(
            tmp_path,
            "--tcf",
            "Model ~s1~_~e1~.tcf",
            "--e1",
            "Q20",
            "Q100",
            "--s1",
            "Wet Season",
            "Dry",
            "--priority-order",
            "s1 e1",
            "--gpu",
            "0,1",
            "2",
            "--batch-name",
            "site.03",
            "--batch-commands=-b -t",
        ),
        0,
    )
    assert report["operation"] == "plan"
    assert report["planned"] == 4
    assert report["gpu_slots"] == [["-pu0", "-pu1"], ["-pu2"]]
    assert report["history_path"] == str(tmp_path / "site.03_runs.csv")
    assert report["command_path"] is None
    assert report["diagnostic_count"] > 0  # missing model remains visible in planning
    assert [row["flags"] for row in report["runs"]] == [
        {"s1": scenario, "e1": event} for scenario in ("Wet Season", "Dry") for event in ("Q20", "Q100")
    ]
    assert report["runs"][0]["arguments"][:2] == ["-b", "-t"]
    assert all(row["status"] == "planned" for row in report["runs"])
    assert len({row["run_key"] for row in report["runs"]}) == 4
    assert not list(tmp_path.iterdir())
    assert SCRIPT.read_bytes() == before


def test_all_numbered_event_and_scenario_options_reach_the_solver_plan(tmp_path: Path) -> None:
    keys = [f"{prefix}{index}" for prefix in ("e", "s") for index in range(1, 10)]
    expected = {key: f"Value{key}" for key in keys}
    options = [arg for key, value in expected.items() for arg in (f"--{key}", value)]
    report = _report(_command(tmp_path, "--tcf", "model.tcf", *options), 0)
    assert report["planned"] == 1
    assert report["runs"][0]["flags"] == expected
    assert report["runs"][0]["arguments"][1:-1] == [
        arg for key, value in expected.items() for arg in (f"-{key}", value)
    ]


def test_named_and_legacy_options_append_in_input_order_with_the_same_resume_keys(tmp_path: Path) -> None:
    model = ["--tcf", "Model_~s2~_~e3~.tcf"]
    mixed = _report(
        _command(tmp_path, *model, "--s2", "Wet", "--var", "E3=q20", "--s2", "Dry", "--e3", "Q50", "Q100"),
        0,
    )
    legacy = _report(
        _command(
            tmp_path,
            *model,
            "--var",
            "s2=Wet",
            "--var",
            "s2=Dry",
            "--run-variable",
            "e3=q20",
            "--var",
            "e3=Q50",
            "--var",
            "e3=Q100",
        ),
        0,
    )
    assert mixed["runs"] == legacy["runs"]
    assert [run["flags"] for run in mixed["runs"]] == [
        {"s2": scenario, "e3": event} for scenario in ("Wet", "Dry") for event in ("q20", "Q50", "Q100")
    ]


@pytest.mark.parametrize(
    ("options", "slots"),
    [
        (["--gpu", "0"], [["-pu0"]]),
        (["--gpu", "0", "1"], [["-pu0"], ["-pu1"]]),
        (["--gpu", "0", "--gpu", "1"], [["-pu0"], ["-pu1"]]),
        (["--gpu", "0,1"], [["-pu0", "-pu1"]]),
        (["--gpu", "0,1", "2,3"], [["-pu0", "-pu1"], ["-pu2", "-pu3"]]),
        (["--gpu", "auto"], [list[str]()]),
    ],
)
def test_gpu_slots_do_not_multiply_the_selected_runs(
    tmp_path: Path, options: list[str], slots: list[list[str]]
) -> None:
    result = _report(_command(tmp_path, "--tcf", "model.tcf", "--e1", "Q20", *options), 0)
    assert result["gpu_slots"] == slots
    assert result["planned"] == 1
    assert result["runs"][0]["flags"] == {"e1": "Q20"}


def test_cli_imports_only_inert_sources_and_can_explicitly_combine_them(tmp_path: Path) -> None:
    source = tmp_path / "input file.bat"
    source.write_text('TUFLOW.exe -b -e1 A "model.tcf"\n', encoding="utf-8")
    extra = tmp_path / "second.txt"
    extra.write_text('TUFLOW.exe -b -e1 B "model.tcf"\n', encoding="utf-8")
    flags = ["--input-file", source.name, "--input-file", extra.name]
    imported = _report(_command(tmp_path, *flags), 0)
    assert imported["mode"] == "textfiles"
    assert [row["source_file"] for row in imported["runs"]] == [str(source), str(extra)]
    combined = _report(
        _command(
            tmp_path,
            *flags,
            "--mode",
            "both",
            "--tcf",
            "model.tcf",
            "--e1",
            "B",
            "C",
        ),
        0,
    )
    assert [row["flags"]["e1"] for row in combined["runs"]] == ["A", "B", "C"]
    assert combined["duplicates_dropped"] == 1
    assert combined["runs"][0]["line_start"] == 1
    assert set(tmp_path.iterdir()) == {source, extra}


@pytest.mark.parametrize(
    ("flags", "code", "message"),
    [
        ([], 1, "--tcf"),
        (["--tcf", "test_~e1~_~s3~.tcf"], 1, "--e1 VALUE --s3 VALUE"),
        (["--e1"], 2, "--e1"),
        (["--s1", " "], 1, "nonblank"),
        (["--e0", "invalid"], 2, "--e0"),
        (["--s10", "invalid"], 2, "--s10"),
        (["--var", "s0=invalid"], 1, "--var"),
        (["--var", "s1= "], 1, "--var"),
        (["--input-file", "f.txt", "--var", "e1=A"], 1, "--mode both"),
        (["--input-file", "f.txt", "--s1", "EXG", "DES"], 1, "--mode both"),
        (["--mode", "parameter_product", "--input-file", "f.txt"], 1, "--input-file"),
        (["--batch-name", "../out"], 1, "BATCH_NAME"),
        (["--batch-name", "AUX"], 1, "BATCH_NAME"),
        (["--gpu", "0", "--gpu", "auto"], 1, "--gpu"),
        (["--gpu", "auto", "1"], 1, "--gpu"),
        (["--gpu", "0,", "1"], 1, "--gpu"),
        (["--gpu"], 2, "--gpu"),
        (["--tcf", "test.tcf", "--gpu", "0,1", "1", "--export-only"], 1, "Duplicate GPU"),
        (["--dry-run", "--run-simulations"], 2, "--dry-run"),
        (["--run-sim"], 2, "--run-sim"),
    ],
)
def test_agent_errors_are_parseable_and_do_not_write(tmp_path: Path, flags: list[str], code: int, message: str) -> None:
    report = _report(_command(tmp_path, *flags), code)
    assert message in report["error"]
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(("name", "stale"), [("RUN_VARIABLES_RAW", {"e1": "OLD"}), ("INPUT_FILES", ["old.bat"])])
def test_refuse_mixed_saved_and_cli_selections(
    tmp_path: Path, name: str, stale: object, capsys: pytest.CaptureFixture[str]
) -> None:
    defaults = runpy.run_path(str(SCRIPT))
    defaults[name] = stale
    args = cli.parse_arguments(["--json", "--run-simulations", "--e1", "NEW"])
    assert cli.execute(args, wrapper_file=tmp_path / "batch.py", defaults=defaults) == 1
    assert "RUN_VARIABLES_RAW and INPUT_FILES to None" in json.loads(capsys.readouterr().out)["error"]
    assert defaults[name] == stale
    assert not list(tmp_path.iterdir())


def test_installed_cli_records_actual_exits_retries_and_skips_by_original_index(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "solver.exe").write_bytes(b"placeholder")
    (tmp_path / "model.tcf").touch()
    defaults = runpy.run_path(str(SCRIPT))
    calls: list[list[int]] = []

    def launch(
        plan: CommandPlan,
        config: RunnerSettings,
        *,
        on_before_launch: Callable[[PlannedRun], None],
        on_observed_completion: Callable[[RunOutcome], None],
        **_kwargs: object,
    ) -> BatchOutcome:
        assert not config.use_live_dashboard
        assert config.wait_time_after_run == 0
        assert config.gpu_devices == ()
        calls.append([run.index for run in plan.runs])
        results: list[RunOutcome] = []
        for run in reversed(plan.runs):
            on_before_launch(run)
            code = 7 if len(calls) == 1 and run.index == 2 else 0
            now = datetime.now()
            item = RunOutcome(run, code, now, now, 100 + run.index, gpu_flags=())
            on_observed_completion(item)
            results.append(item)
        return BatchOutcome(plan.runs, tuple(results))

    monkeypatch.setattr(workflow, "launch_plan", launch)
    args = cli.parse_arguments(
        [
            "--run-simulations",
            "--solver-exe",
            "solver.exe",
            "--tcf",
            "model.tcf",
            "--var",
            "e1=A",
            "--var",
            "e1=B",
            "--no-preflight",
            "--launch-delay",
            "0",
            "--gpu",
            "auto",
            "--json",
        ],
        installed=True,
    )
    assert not cli.should_pause(args, defaults)

    def run(expected: int) -> dict[str, Any]:
        assert cli.execute(args, wrapper_file=SCRIPT, defaults=defaults) == expected
        return json.loads(capsys.readouterr().out)

    first = run(1)
    assert first["succeeded"] == first["failed"] == 1
    assert first["runs"][1]["return_code"] == 7
    assert first["runs"][1]["pid"] == 102
    assert first["runs"][1]["status"] == "failed"
    history = tmp_path / "tuflow_runner_runs.csv"
    assert first["history_path"] == str(history)
    assert first["runs"][1]["run_key"] in history.read_text(encoding="utf-8")
    second = run(0)
    assert [row["status"] for row in second["runs"]] == ["skipped", "succeeded"]
    assert [row["run_index"] for row in second["runs"]] == [1, 2]
    assert second["skipped"] == 1
    assert not (tmp_path / "tuflow_runner.txt").exists()
    snapshot = history.read_bytes()
    third = run(0)
    assert third["skipped"] == 2
    assert third["succeeded"] == third["failed"] == 0
    assert history.read_bytes() == snapshot
    assert calls == [[1, 2], [2]]


def test_interruption_preserves_unobserved_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "solver.exe").touch()

    def interrupt(plan: CommandPlan, _settings: RunnerSettings, **_kwargs: object) -> BatchOutcome:
        return BatchOutcome(plan.runs, (), interrupted=True)

    monkeypatch.setattr(workflow, "launch_plan", interrupt)
    args = cli.parse_arguments(
        [
            "--json",
            "--tcf",
            "model.tcf",
            "--solver-exe",
            "solver.exe",
            "--no-preflight",
            "--no-export",
            "--run-simulations",
        ]
    )
    assert cli.execute(args, wrapper_file=tmp_path / "batch.py", defaults=runpy.run_path(str(SCRIPT))) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["interrupted"]
    assert report["unobserved"] == 1
    assert report["runs"][0]["status"] == "unobserved"
    assert report["skipped"] == 0


def test_solver_output_cannot_corrupt_json(tmp_path: Path) -> None:
    # With automatic GPU placement the exact argv is "-b test.tcf", also
    # valid for CPython. Exercise a real child without needing a licence.
    if sys.platform == "win32":
        solver = Path(sys.executable)
    else:
        solver = tmp_path / "test.exe"
        solver.symlink_to(sys.executable)
    (tmp_path / "test.tcf").write_text("print('noisy solver')\nraise SystemExit(7)\n", encoding="utf-8")
    result = _command(
        tmp_path,
        "--tcf",
        "test.tcf",
        "--solver-exe",
        str(solver),
        "--gpu",
        "auto",
        "--run-simulations",
        "--launch-delay",
        "0",
        "--no-preflight",
    )
    report = _report(result, 1)
    assert "noisy solver" in result.stderr
    assert report["failed"] == 1
    assert report["runs"][0]["return_code"] == 7
    assert report["runs"][0]["gpu_flags"] == []


def test_named_batch_refuses_to_replace_its_input_and_preserves_linked_working_path(tmp_path: Path) -> None:
    model = tmp_path / "project"
    model.mkdir()
    alias = tmp_path / "linked"
    try:
        alias.symlink_to(model, target_is_directory=True)
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"Directory symlinks unavailable on this host: {exc}")
    original = b'TUFLOW.exe -b -e1 A "model.tcf"\n'
    (model / "selected.txt").write_bytes(original)
    args = ["--working-directory", str(alias), "--batch-name", "selected", "--input-file", "selected.txt"]
    report = _report(_command(tmp_path, *args), 0)
    assert report["working_directory"] == str(alias)
    assert report["history_path"] == str(alias / "selected_runs.csv")
    conflict = _report(_command(tmp_path, *args, "--export-only"), 1)
    assert "protected" in conflict["error"]
    assert (model / "selected.txt").read_bytes() == original
    assert not (model / "selected_runs.csv").exists()


def test_preflight_json_distinguishes_strict_failure_from_a_solver_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def failed_check(plan: CommandPlan, *, report_csv: Path) -> bool:
        assert len(plan.runs) == 1
        assert report_csv == tmp_path / "checks.csv"
        return False

    monkeypatch.setattr(workflow, "check_plan_only", failed_check)
    args = cli.parse_arguments(
        ["--json", "--tcf", "model.tcf", "--preflight-only", "--no-export", "--preflight-report", "checks.csv"]
    )
    assert cli.execute(args, wrapper_file=tmp_path / "batch.py", defaults=runpy.run_path(str(SCRIPT))) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["preflight_passed"] is False
    assert report["failed"] == report["succeeded"] == 0
    assert not list(tmp_path.iterdir())
