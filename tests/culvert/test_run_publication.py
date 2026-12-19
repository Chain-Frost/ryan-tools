"""Validate completed output sets and retain the prior run on publication errors."""

import json
from pathlib import Path

import pytest

from ryan_library.functions.culvert.config import parse_project_bytes
from ryan_library.functions.culvert.run_manifest import (
    read_verified_manifest,
    staged_run,
    workflow_outputs,
    write_run_manifest,
)

_PROJECT = b'{"schema_version": 1, "name": "test", "crossings": [{"name": "A", "groups": [{"name": "P", "barrel": {"shape": "circular", "diameter_mm": 1200, "length_m": 10, "inlet_invert_elevation_m": 1, "outlet_invert_elevation_m": 0, "roughness_manning_n": 0.013, "material": "concrete_pipe"}}]}], "scenarios": [{"name": "Event", "discharge_m3s": 1, "tailwater": {"type": "fixed", "elevation_m": 0}}]}'


def _write_run(stage: Path, label: str) -> None:
    for name in workflow_outputs("design"):
        (stage / name).write_text(label, encoding="utf-8")
    write_run_manifest(parse_project_bytes(_PROJECT, ".json"), stage, "design", workflow_outputs("design"))


def test_stage_failure_leaves_previous_run_unchanged(tmp_path: Path) -> None:
    with staged_run(tmp_path, "design") as stage:
        _write_run(stage, "first")
    before = {path.name: path.read_bytes() for path in tmp_path.iterdir()}
    with pytest.raises(RuntimeError, match="injected"), staged_run(tmp_path, "design") as stage:  # noqa: PT012 - exercise interrupted staging
        _write_run(stage, "second")
        msg = "injected"
        raise RuntimeError(msg)
    assert {path.name: path.read_bytes() for path in tmp_path.iterdir()} == before
    assert read_verified_manifest(tmp_path, "design") is not None


def test_publication_failure_rolls_back(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with staged_run(tmp_path, "design") as stage:
        _write_run(stage, "first")
    before = {path.name: path.read_bytes() for path in tmp_path.iterdir()}
    replace = Path.replace

    def fail_replace(path: Path, target: Path) -> Path:
        if path.name == "design_results.md" and path.parent.name.startswith(".design_stage_"):
            msg = "injected publication failure"
            raise OSError(msg)
        return replace(path, target)

    monkeypatch.setattr(Path, "replace", fail_replace)
    with pytest.raises(OSError, match="injected"), staged_run(tmp_path, "design") as stage:
        _write_run(stage, "second")
    assert {path.name: path.read_bytes() for path in tmp_path.iterdir()} == before
    assert read_verified_manifest(tmp_path, "design") is not None


def test_pending_marker_refuses_legacy_or_completed_reports(tmp_path: Path) -> None:
    (tmp_path / ".scenario_publication.pending").write_text(".scenario_stage_interrupted", encoding="utf-8")
    (tmp_path / "scenario_results.json").write_text(json.dumps([]), encoding="utf-8")
    with pytest.raises(ValueError, match="Incomplete or active"):
        read_verified_manifest(tmp_path, "scenario", allow_legacy=True)
    with pytest.raises(ValueError, match="Incomplete or active"), staged_run(tmp_path, "scenario"):
        pytest.fail("Must refuse active/interrupted publication")


def test_successful_replacement_does_not_touch_other_outputs(tmp_path: Path) -> None:
    (tmp_path / "rating_curve.json").write_bytes(b"unrelated")
    (tmp_path / "design_audit.xlsx").write_bytes(b"previous workbook")
    with staged_run(tmp_path, "design") as stage:
        _write_run(stage, "first")
    with staged_run(tmp_path, "design") as stage:
        _write_run(stage, "second")
    assert (tmp_path / "rating_curve.json").read_bytes() == b"unrelated"
    assert (tmp_path / "design_audit.xlsx").read_bytes() == b"previous workbook"
    assert (tmp_path / "design_results.json").read_text(encoding="utf-8") == "second"
    assert read_verified_manifest(tmp_path, "design") is not None


def test_failed_rollback_retains_pending_marker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with staged_run(tmp_path, "design") as stage:
        _write_run(stage, "first")
    replace = Path.replace

    def fail_replace(path: Path, target: Path) -> Path:
        if path.name == "design_results.md" and (
            path.parent.name.startswith(".design_stage_") or path.parent.name == "previous"
        ):
            msg = "injected failure"
            raise OSError(msg)
        return replace(path, target)

    monkeypatch.setattr(Path, "replace", fail_replace)
    with pytest.raises(OSError, match="injected"), staged_run(tmp_path, "design") as stage:
        _write_run(stage, "second")
    marker = tmp_path / ".design_publication.pending"
    backup = tmp_path / marker.read_text(encoding="utf-8").strip() / "previous"
    assert (backup / "design_results.md").read_text(encoding="utf-8") == "first"
    with pytest.raises(ValueError, match="Incomplete or active"):
        read_verified_manifest(tmp_path, "design")
