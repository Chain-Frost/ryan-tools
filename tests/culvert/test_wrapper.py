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


def _add_uncertainty_study(path: Path, statuses: list[str]) -> None:
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["uncertainty_studies"] = [
        {
            "name": "Flow sensitivity",
            "sampling_mode": "bounded_sweep",
            "sample_count": 2,
            "aggregation_statuses": statuses,
            "percentiles": [0, 37.5, 100],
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


@pytest.mark.parametrize(
    ("statuses", "eligible_count"),
    [(["valid", "valid_with_advisory"], 2), (["approximate"], 0)],
)
def test_wrapper_uncertainty_writes_complete_study_outputs(
    tmp_path: Path, statuses: list[str], eligible_count: int
) -> None:
    project_path = _write_project(tmp_path / "project.json", discharge=4)
    _add_uncertainty_study(project_path, statuses)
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
    summary = payload["summaries"][0]
    assert summary["eligible_count"] == eligible_count
    assert "Evaluated 2 uncertainty evaluations" in completed.stdout + completed.stderr
    _assert_manifest(output, "uncertainty", project_path)
    _report_and_verify(tmp_path, "uncertainty", "Evaluations", 2)
    workbook = load_workbook(output / "uncertainty_audit.xlsx", read_only=True)
    try:
        expected = [
            (
                result_id,
                saved["crossing"],
                saved["scenario"],
                saved["alternative"],
                saved["eligible_count"],
                metric["metric"],
                metric["unit"],
                metric["count"],
                percentile,
                value,
            )
            for result_id, saved in enumerate(payload["summaries"], 1)
            for metric in saved["metrics"]
            for percentile, value in metric["percentiles"]
        ]
        headers, *rows = workbook["Percentiles"].values
        assert headers == (
            "result_id",
            "crossing",
            "scenario",
            "alternative",
            "eligible_count",
            "metric",
            "unit",
            "count",
            "percentile",
            "percentile_value",
        )
        assert len(rows) == len(expected) == (len(summary["metrics"]) * 3 if eligible_count else 0)
        for actual, saved in zip(rows, expected, strict=True):
            assert actual[:-1] == saved[:-1]
            assert actual[-1] == pytest.approx(saved[-1], rel=1e-15, abs=0.0)
        _, *metrics = workbook["Metrics"].values
        assert [row[3] for row in metrics] == [metric["count"] for metric in summary["metrics"]]
        _, *evaluations = workbook["Evaluations"].values
        assert [row[7] for row in evaluations] == [item["status"] in statuses for item in payload["evaluations"]]
    finally:
        workbook.close()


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


@pytest.mark.parametrize("use_default", [False, True])
def test_wrapper_rating_defaults_support_low_flow_scenario(tmp_path: Path, use_default: bool) -> None:
    project_path = _write_project(tmp_path / "low-flow.json", discharge=0.005)
    project = json.loads(project_path.read_text(encoding="utf-8"))
    project["source"] = "Optional project source"
    project["crossings"][0]["notes"] = "Optional crossing note"
    if use_default:
        barrel = project["crossings"][0]["groups"][0]["barrel"]
        barrel.update(material="corrugated_steel", csp_corrugation="75x25")
        del barrel["roughness_manning_n"]
    project_path.write_text(json.dumps(project), encoding="utf-8")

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
    _report_and_verify(tmp_path, "rating", "Summary", 11)
    output = tmp_path / "culvert_results"
    points = json.loads((output / "rating_curve.json").read_text(encoding="utf-8"))
    selection = points[0]["group_roughness"][0]
    assert all(point["group_roughness"][0] == selection for point in points)
    if use_default:
        assert selection["roughness_selection_basis"] == "mrwa_csp_table"
        assert selection["roughness_source"]["source_id"]
    else:
        assert selection["roughness_selection_basis"] == "user_override"
        assert selection["adopted_roughness_manning_n"] == 0.013
    workbook = load_workbook(output / "rating_audit.xlsx", read_only=True)
    try:
        adopted = {str(row[0]): row[1] for row in workbook["Adopted Parameters"].values}
        assert adopted["[0].group_roughness[0].adopted_roughness_manning_n"] == selection["adopted_roughness_manning_n"]
        assert adopted["[0].group_roughness[0].roughness_selection_basis"] == selection["roughness_selection_basis"]
        inputs = {str(row[0]): row[1] for row in workbook["Effective inputs"].values}
        assert inputs["effective_project.source"] == "Optional project source"
        assert inputs["effective_project.crossings[0].notes"] == "Optional crossing note"
        if use_default:
            assert (
                adopted["[0].group_roughness[0].roughness_source.source_id"]
                == selection["roughness_source"]["source_id"]
            )
            assert any(
                "group_roughness[0].roughness_source" in str(row[0]) for row in workbook["Reference Links"].values
            )
    finally:
        workbook.close()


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
    _report_and_verify(tmp_path, "design", "Summary", 2)
    output = tmp_path / "culvert_results"
    assessments = json.loads((output / "design_results.json").read_text(encoding="utf-8"))["assessments"]
    workbook = load_workbook(output / "design_audit.xlsx", read_only=True)
    try:
        _, *ranking = workbook["Candidate ranking"].values
        _, *checks = workbook["Criterion checks"].values
        assert len(checks) == 4
        assert len(ranking) == 2
        for result_id, (candidate, row) in enumerate(zip(assessments, ranking, strict=True), 1):
            key = candidate["ranking_key"]
            assert row == (
                result_id,
                key["feasibility_priority"],
                pytest.approx(key["total_full_area_m2"]),
                key["total_barrels"],
                candidate["candidate"],
            )
            headwater = candidate["scenario_results"][0]["headwater_elevation_m"]
            assert (
                result_id,
                candidate["candidate"],
                "Design",
                "maximum_headwater_elevation",
                pytest.approx(headwater, rel=1e-14),
                "<=",
                12,
                "m",
                True,
                None,
            ) in checks
    finally:
        workbook.close()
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


def test_report_preserves_sealed_outputs_and_rejects_tampering(tmp_path: Path) -> None:
    project = _write_project(tmp_path / "project.json", discharge=4.0)
    args = ["--directory", str(tmp_path), "--project", str(project), "--no-pause"]
    subprocess.run(
        [sys.executable, str(WRAPPER), "analyse", *args], check=True, env=_environment(), capture_output=True
    )
    out = tmp_path / "culvert_results"
    target = out / "scenario_results.md"
    before = target.stat().st_mtime_ns
    command = [sys.executable, str(WRAPPER), "report", *args]
    subprocess.run(command, check=True, env=_environment(), capture_output=True)
    assert target.stat().st_mtime_ns == before
    (out / "scenario_results.csv").write_bytes(b"changed")
    failed = subprocess.run([*command, "--audit-workbook"], check=False, env=_environment(), capture_output=True)
    assert failed.returncode == 1
    assert not (out / "scenario_audit.xlsx").exists()


def _report_and_verify(directory: Path, workflow: str, sheet: str, count: int) -> None:
    output = directory / "culvert_results"
    before = {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in output.iterdir()}
    args = [
        sys.executable,
        str(WRAPPER),
        "report",
        "--report-workflow",
        workflow,
        "--audit-workbook",
        "--directory",
        str(directory),
        "--no-pause",
    ]
    completed = subprocess.run(args, check=False, capture_output=True, text=True, env=_environment())
    assert completed.returncode == 0, completed.stderr
    workbook = output / f"{workflow}_audit.xlsx"
    book = load_workbook(workbook, read_only=True)
    try:
        assert book[sheet].max_row == count + 1
        assert "Effective inputs" in book.sheetnames
        assert "Calculation Trace" in book.sheetnames
    finally:
        book.close()
    assert before == {name: hashlib.sha256((output / name).read_bytes()).hexdigest() for name in before}
    previous = workbook.read_bytes()
    repeated = subprocess.run(args, check=False, capture_output=True, text=True, env=_environment())
    assert repeated.returncode == 1
    assert workbook.read_bytes() == previous
