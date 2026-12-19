"""Process-boundary smoke tests for the maintained culvert wrapper."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from openpyxl import load_workbook

PROJECT_ROOT = Path(__file__).resolve().parents[2]
WRAPPER = PROJECT_ROOT / "ryan-scripts" / "culvert.py"


def _environment() -> dict[str, str]:
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(
        (str(PROJECT_ROOT), str(PROJECT_ROOT / "vendor" / "ryan_culverts" / "src"))
    )
    return environment


def _write_project(path: Path, *, discharge: float) -> Path:
    path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "name": "Smoke test",
                "crossings": [
                    {
                        "name": "Crossing",
                        "groups": [
                            {
                                "name": "Pipes",
                                "quantity": 2,
                                "barrel": {
                                    "shape": "circular",
                                    "diameter_mm": 1200,
                                    "length_m": 40,
                                    "inlet_invert_elevation_m": 10,
                                    "outlet_invert_elevation_m": 9.5,
                                    "roughness_manning_n": 0.013,
                                    "material": "concrete_pipe",
                                },
                            }
                        ],
                    }
                ],
                "scenarios": [
                    {
                        "name": "Design",
                        "discharge_m3s": discharge,
                        "tailwater": {"type": "fixed", "elevation_m": 10},
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    return path


def test_wrapper_analyse_writes_expected_outputs(tmp_path: Path) -> None:
    project_path = _write_project(tmp_path / "project.json", discharge=4.0)

    completed = subprocess.run(
        [
            sys.executable,
            str(WRAPPER),
            "analyse",
            "--directory",
            str(tmp_path),
            "--project",
            str(project_path),
            "--no-pause",
        ],
        check=False,
        capture_output=True,
        text=True,
        env=_environment(),
    )

    assert completed.returncode == 0, completed.stderr
    assert (tmp_path / "culvert_results" / "scenario_results.json").is_file()
    assert (tmp_path / "culvert_results" / "scenario_results.csv").is_file()
    assert (tmp_path / "culvert_results" / "scenario_results.md").is_file()
    directory = tmp_path / "culvert_results"
    manifest = json.loads((directory / "scenario_manifest.json").read_text(encoding="utf-8"))
    assert manifest["status"] == "outputs_written"
    assert manifest["effective_project"]["name"] == "Smoke test"
    assert manifest["execution"]["command"] == "analyse"
    _assert_input_receipt(manifest["input_artifacts"][0], project_path, "project")
    for name, digest in manifest["output_sha256"].items():
        assert hashlib.sha256((directory / name).read_bytes()).hexdigest() == digest


def _assert_input_receipt(receipt: dict[str, object], path: Path, role: str) -> None:
    raw = path.read_bytes()
    assert receipt == {
        "role": role,
        "path": str(path.absolute()),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "byte_count": len(raw),
    }


def _assert_manifest(directory: Path, workflow: str, project_path: Path) -> dict[str, object]:
    manifest = json.loads((directory / f"{workflow}_manifest.json").read_text(encoding="utf-8"))
    assert manifest["workflow"] == workflow
    _assert_input_receipt(manifest["input_artifacts"][0], project_path, "project")
    for name, digest in manifest["output_sha256"].items():
        assert hashlib.sha256((directory / name).read_bytes()).hexdigest() == digest
    return manifest


def _add_uncertainty_study(path: Path) -> None:
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["uncertainty_studies"] = [
        {
            "name": "Flow sensitivity",
            "sampling_mode": "bounded_sweep",
            "sample_count": 2,
            "parameters": [
                {
                    "parameter": "discharge",
                    "bounds": {"lower": 2, "upper": 4, "unit": "m3/s"},
                    "source": {
                        "source_id": "SMOKE",
                        "publication": "Synthetic wrapper example",
                        "edition": "1",
                        "locator": "Test fixture",
                        "applicability": "Synthetic test only.",
                    },
                }
            ],
        }
    ]
    path.write_text(json.dumps(payload), encoding="utf-8")


def test_wrapper_uncertainty_writes_complete_study_outputs(tmp_path: Path) -> None:
    project_path = _write_project(tmp_path / "project.json", discharge=4)
    _add_uncertainty_study(project_path)
    completed = subprocess.run(
        [
            sys.executable,
            str(WRAPPER),
            "uncertainty",
            "--directory",
            str(tmp_path),
            "--project",
            str(project_path),
            "--study",
            "Flow sensitivity",
            "--console-log-level",
            "SUCCESS",
            "--no-pause",
        ],
        check=False,
        capture_output=True,
        text=True,
        env=_environment(),
    )
    assert completed.returncode == 0, completed.stderr
    output = tmp_path / "culvert_results"
    for filename in (
        "uncertainty_results.json",
        "uncertainty_results.csv",
        "uncertainty_summary.csv",
        "uncertainty_results.md",
    ):
        assert (output / filename).is_file()
    payload = json.loads((output / "uncertainty_results.json").read_text(encoding="utf-8"))
    assert len(payload["evaluations"]) == 2
    assert payload["summaries"][0]["eligible_count"] == 2
    assert "Evaluated 2 uncertainty evaluations" in completed.stdout + completed.stderr
    _assert_manifest(output, "uncertainty", project_path)


def test_wrapper_uncertainty_missing_study_returns_one(tmp_path: Path) -> None:
    project_path = _write_project(tmp_path / "project.json", discharge=4)
    completed = subprocess.run(
        [
            sys.executable,
            str(WRAPPER),
            "uncertainty",
            "--directory",
            str(tmp_path),
            "--project",
            str(project_path),
            "--no-pause",
        ],
        check=False,
        capture_output=True,
        text=True,
        env=_environment(),
    )
    assert completed.returncode == 1
    assert not (tmp_path / "culvert_results" / "uncertainty_results.json").exists()


def test_wrapper_missing_working_directory_returns_one(tmp_path: Path) -> None:
    missing = tmp_path / "missing"

    completed = subprocess.run(
        [sys.executable, str(WRAPPER), "analyse", "--directory", str(missing), "--no-pause"],
        check=False,
        capture_output=True,
        text=True,
        env=_environment(),
    )

    assert completed.returncode == 1
    assert not missing.exists()


def test_wrapper_report_uses_saved_results_without_project_or_solve(tmp_path: Path) -> None:
    output = tmp_path / "culvert_results"
    output.mkdir()
    (output / "scenario_results.json").write_text(
        json.dumps(
            [
                {
                    "alternative": None,
                    "crossing": "Saved crossing",
                    "scenario": "Saved event",
                    "discharge_m3s": 2.0,
                    "headwater_elevation_m": 11.0,
                    "tailwater_elevation_m": 9.5,
                    "maximum_outlet_velocity_ms": 1.2,
                    "status": "valid",
                    "warning_codes": [],
                    "applicability_codes": [],
                }
            ]
        ),
        encoding="utf-8",
    )

    completed = subprocess.run(
        [
            sys.executable,
            str(WRAPPER),
            "report",
            "--audit-workbook",
            "--directory",
            str(tmp_path),
            "--project",
            "does-not-exist.json",
            "--no-pause",
        ],
        check=False,
        capture_output=True,
        text=True,
        env=_environment(),
    )

    assert completed.returncode == 0, completed.stderr
    assert "Saved crossing" in (output / "scenario_results.md").read_text(encoding="utf-8")
    assert (output / "scenario_audit.xlsx").is_file()


def test_wrapper_rejects_invalid_console_log_level_without_traceback() -> None:
    completed = subprocess.run(
        [
            sys.executable,
            str(WRAPPER),
            "analyse",
            "--console-log-level",
            "not-a-log-level",
            "--no-pause",
        ],
        check=False,
        capture_output=True,
        text=True,
        env=_environment(),
    )

    assert completed.returncode == 2
    assert "Traceback" not in completed.stderr


def test_wrapper_rating_defaults_support_low_flow_scenario(tmp_path: Path) -> None:
    project_path = _write_project(tmp_path / "low-flow.json", discharge=0.005)

    completed = subprocess.run(
        [
            sys.executable,
            str(WRAPPER),
            "rating",
            "--directory",
            str(tmp_path),
            "--project",
            str(project_path),
            "--no-pause",
        ],
        check=False,
        capture_output=True,
        text=True,
        env=_environment(),
    )

    assert completed.returncode == 0, completed.stderr
    assert (tmp_path / "culvert_results" / "rating_curve.csv").is_file()
    assert (tmp_path / "culvert_results" / "rating_curve.json").is_file()
    _assert_manifest(tmp_path / "culvert_results", "rating", project_path)


def test_wrapper_design_manifest_records_criteria(tmp_path: Path) -> None:
    project_path = _write_project(tmp_path / "project.json", discharge=4)
    completed = subprocess.run(
        [
            sys.executable,
            str(WRAPPER),
            "design",
            "--directory",
            str(tmp_path),
            "--project",
            str(project_path),
            "--diameters-mm",
            "1200",
            "1500",
            "--max-headwater-elevation",
            "12",
            "--no-pause",
        ],
        check=False,
        capture_output=True,
        text=True,
        env=_environment(),
    )
    assert completed.returncode == 0, completed.stderr
    manifest = _assert_manifest(tmp_path / "culvert_results", "design", project_path)
    assert manifest["execution"] == {
        "crossing": "Crossing",
        "criteria": {
            "maximum_headwater_elevation_m": 12.0,
            "maximum_headwater_depth_m": None,
            "maximum_headwater_ratio": None,
            "minimum_freeboard_m": None,
            "maximum_outlet_velocity_ms": None,
            "maximum_roadway_discharge_m3s": None,
            "maximum_barrel_count": None,
            "maximum_total_structure_width_m": None,
            "require_resolved_result": True,
        },
        "quantities": [2],
        "diameters_mm": [1200.0, 1500.0],
        "spans_mm": None,
        "rises_mm": None,
    }


def _write_target_headwater_uncertainty_project(path: Path, *, select_one: bool) -> Path:
    payload = {
        "schema_version": 1,
        "name": "Target-headwater uncertainty",
        "crossings": [
            {
                "name": "Small",
                "groups": [
                    {
                        "name": "Pipe",
                        "quantity": 1,
                        "barrel": {
                            "shape": "circular",
                            "diameter_mm": 600,
                            "length_m": 40,
                            "inlet_invert_elevation_m": 10,
                            "outlet_invert_elevation_m": 9.5,
                            "roughness_manning_n": 0.013,
                            "material": "concrete_pipe",
                        },
                    }
                ],
            },
            {
                "name": "Large",
                "groups": [
                    {
                        "name": "Pipe",
                        "quantity": 1,
                        "barrel": {
                            "shape": "circular",
                            "diameter_mm": 1800,
                            "length_m": 40,
                            "inlet_invert_elevation_m": 10,
                            "outlet_invert_elevation_m": 9.5,
                            "roughness_manning_n": 0.013,
                            "material": "concrete_pipe",
                        },
                    }
                ],
            },
        ],
        "scenarios": [
            {
                "name": "Base",
                "discharge_m3s": 1,
                "tailwater": {"type": "fixed", "elevation_m": 9.5},
            }
        ],
        "uncertainty_studies": [
            {
                "name": "Target study",
                "sampling_mode": "bounded_sweep",
                "sample_count": 1,
                "crossing_names": ["Large"] if select_one else [],
                "parameters": [
                    {
                        "parameter": "manning_roughness",
                        "bounds": {"lower": 0.013, "upper": 0.013, "unit": "s/m^(1/3)"},
                        "source": {
                            "source_id": "SMOKE",
                            "publication": "Synthetic wrapper example",
                            "edition": "1",
                            "locator": "Test fixture",
                            "applicability": "Synthetic test only.",
                        },
                    }
                ],
            }
        ],
    }
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def test_wrapper_uncertainty_target_event_uses_selected_study_crossing(tmp_path: Path) -> None:
    project_path = _write_target_headwater_uncertainty_project(tmp_path / "project.json", select_one=True)
    events_path = tmp_path / "events.csv"
    events_path.write_text("name,target_headwater_elevation_m\nTarget,11.2\n", encoding="utf-8")

    completed = subprocess.run(
        [
            sys.executable,
            str(WRAPPER),
            "uncertainty",
            "--directory",
            str(tmp_path),
            "--project",
            str(project_path),
            "--study",
            "Target study",
            "--events-csv",
            str(events_path),
            "--no-pause",
        ],
        check=False,
        capture_output=True,
        text=True,
        env=_environment(),
    )

    assert completed.returncode == 0, completed.stderr
    payload = json.loads((tmp_path / "culvert_results" / "uncertainty_results.json").read_text(encoding="utf-8"))
    evaluation = payload["evaluations"][0]
    assert evaluation["crossing"] == "Large"
    assert abs(evaluation["result"]["target_headwater_residual_m"]) < 1e-4
    manifest = json.loads((tmp_path / "culvert_results" / "uncertainty_manifest.json").read_text(encoding="utf-8"))
    _assert_input_receipt(manifest["input_artifacts"][1], events_path, "events")


def test_wrapper_uncertainty_rejects_ambiguous_target_headwater_event(tmp_path: Path) -> None:
    project_path = _write_target_headwater_uncertainty_project(tmp_path / "project.json", select_one=False)
    events_path = tmp_path / "events.csv"
    events_path.write_text("name,target_headwater_elevation_m\nTarget,11.2\n", encoding="utf-8")

    completed = subprocess.run(
        [
            sys.executable,
            str(WRAPPER),
            "uncertainty",
            "--directory",
            str(tmp_path),
            "--project",
            str(project_path),
            "--study",
            "Target study",
            "--events-csv",
            str(events_path),
            "--no-pause",
        ],
        check=False,
        capture_output=True,
        text=True,
        env=_environment(),
    )

    assert completed.returncode == 1
    assert "exactly one crossing or alternative" in completed.stdout + completed.stderr
    assert not (tmp_path / "culvert_results" / "uncertainty_results.json").exists()


@pytest.mark.parametrize(
    ("command", "workflow", "options"),
    [
        ("analyse", "scenario", ()),
        ("design", "design", ("--diameters-mm", "1200", "1500", "--max-headwater-elevation", "12")),
        ("rating", "rating", ("--points", "3")),
        ("uncertainty", "uncertainty", ()),
    ],
)
def test_all_saved_workflow_audits(tmp_path: Path, command: str, workflow: str, options: tuple[str, ...]) -> None:
    project_path = _write_project(tmp_path / "project.json", discharge=4)
    project = json.loads(project_path.read_text(encoding="utf-8"))
    project["source"] = "Optional project source"
    project["crossings"][0]["notes"] = "Optional crossing note"
    project["crossings"][0]["groups"][0]["barrel"].update(
        material="corrugated_steel",
        csp_corrugation="75x25",
    )
    del project["crossings"][0]["groups"][0]["barrel"]["roughness_manning_n"]
    project_path.write_text(json.dumps(project), encoding="utf-8")
    if command == "uncertainty":
        _add_uncertainty_study(project_path)
    events = tmp_path / "events.csv"
    events.write_text(
        "name,discharge_m3s,source,notes\nDesign,4,External hydrology,Optional event note\n", encoding="utf-8"
    )

    def run(*args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(WRAPPER), *args, "--directory", str(tmp_path), "--no-pause"],
            check=False,
            capture_output=True,
            text=True,
            env=_environment(),
        )

    completed = run(command, "--project", str(project_path), "--events-csv", str(events), *options)
    assert completed.returncode == 0, completed.stderr
    output = tmp_path / "culvert_results"
    manifest = json.loads((output / f"{workflow}_manifest.json").read_text(encoding="utf-8"))
    assert manifest["effective_project"]["source"] == "Optional project source"
    assert manifest["effective_project"]["scenarios"][0]["source"] == "External hydrology"
    before = {name: (output / name).read_bytes() for name in manifest["output_sha256"]}
    completed = run("report", "--report-workflow", workflow, "--audit-workbook", "--project", "missing.json")
    assert completed.returncode == 0, completed.stderr
    book = load_workbook(output / f"{workflow}_audit.xlsx", read_only=True)
    try:
        inputs = list(book["Run Inputs"].values)
        assert ("effective_project.source", "Optional project source") in inputs
        assert ("effective_project.crossings[0].notes", "Optional crossing note") in inputs
        assert ("effective_project.scenarios[0].source", "External hydrology") in inputs
        assert ("effective_project.scenarios[0].notes", "Optional event note") in inputs
        assert ("manifest_verified", True) in list(book["Run Metadata"].values)
        assert any("adopted_roughness_manning_n" in str(row[1]) for row in book["Adopted Parameters"].values)
        assert len(list(book["References"].values)) > 1
        if workflow == "uncertainty":
            assert {"Study Summaries", "Study Metrics"} <= set(book.sheetnames)
        if workflow == "design":
            assert ("execution.criteria.maximum_headwater_elevation_m", 12) in inputs
    finally:
        book.close()
    assert all((output / name).read_bytes() == raw for name, raw in before.items())
    assert run("report", "--report-workflow", workflow, "--audit-workbook").returncode == 1
    # Tampering with a non-JSON output also invalidates completion.
    non_json = next(name for name in before if not name.endswith(".json"))
    (output / non_json).write_bytes(b"changed")
    assert run("report", "--report-workflow", workflow).returncode == 1
