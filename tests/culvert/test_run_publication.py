"""Verify the culvert publication boundary and sealed audit failure handling."""

import hashlib
import json
import os
from pathlib import Path

import pytest
from openpyxl import load_workbook

from ryan_library.functions.culvert.audit_workbook import export_run_audit_workbook
from ryan_library.functions.culvert.run_manifest import (
    WORKFLOW_OUTPUTS,
    project_digest,
    staged_run,
    verified_run_manifest,
)


def _seal(stage: Path, workflow: str, payload: object) -> None:
    names = WORKFLOW_OUTPUTS[workflow]
    for name in names:
        (stage / name).write_text(json.dumps(payload) if name == names[0] else "companion", encoding="utf-8")
    project: dict[str, object] = {"name": "=1+1"}
    manifest = {
        "manifest_version": 1,
        "workflow": workflow,
        "status": "outputs_written",
        "effective_project": project,
        "effective_project_sha256": project_digest(project),
        "output_sha256": {name: hashlib.sha256((stage / name).read_bytes()).hexdigest() for name in names},
    }
    (stage / f"{workflow}_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")


def test_successful_publication_and_collision(tmp_path: Path) -> None:
    destination = tmp_path / "run"
    with staged_run(destination, "rating") as stage:
        _seal(stage, "rating", [{"crossing": "001", "status": "failed", "discharge_m3s": 0}])
        assert not (destination / "rating_curve.json").exists()
    source = destination / "rating_curve.json"
    assert verified_run_manifest(source, source.read_bytes(), "rating") is not None
    before = {file.name: file.read_bytes() for file in destination.iterdir()}
    with pytest.raises(FileExistsError), staged_run(destination, "rating"):
        pytest.fail("Existing run must not be overwritten.")
    assert before == {file.name: file.read_bytes() for file in destination.iterdir()}
    target = destination / "rating_audit.xlsx"
    export_run_audit_workbook(source, target, "rating")
    book = load_workbook(target, read_only=True)
    try:
        assert book["Summary"]["B2"].value == "001"
        assert book["Summary"]["C2"].value == 0
    finally:
        book.close()
    (destination / "rating_curve.csv").write_text("tampered", encoding="utf-8")
    with pytest.raises(ValueError, match="Missing or changed rating output"):
        export_run_audit_workbook(source, destination / "new.xlsx", "rating")
    assert not (destination / "new.xlsx").exists()


def test_midpublication_failure_rolls_back_only_own_links(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    destination = tmp_path / "run"
    destination.mkdir()
    (destination / "unrelated.txt").write_text("keep", encoding="utf-8")
    link = os.link

    def fail_second(source: Path, target: Path) -> None:
        if target.name == "rating_curve.csv":
            msg = "injected publication failure"
            raise OSError(msg)
        link(source, target)

    monkeypatch.setattr(os, "link", fail_second)
    with pytest.raises(OSError, match="injected"), staged_run(destination, "rating") as stage:
        _seal(stage, "rating", [])
    assert [p.name for p in destination.iterdir()] == ["unrelated.txt"]
    monkeypatch.setattr(os, "link", link)
    with staged_run(destination, "rating") as stage:
        _seal(stage, "rating", [])
    assert (destination / "rating_manifest.json").is_file()


def test_pending_marker_refuses_legacy_report(tmp_path: Path) -> None:
    source = tmp_path / "scenario_results.json"
    source.write_text("[]", encoding="utf-8")
    (tmp_path / ".scenario_publication_pending").write_text("interrupted", encoding="utf-8")
    with pytest.raises(ValueError, match="Interrupted or active"):
        export_run_audit_workbook(source, tmp_path / "audit.xlsx", "scenario")
    assert not (tmp_path / "audit.xlsx").exists()


def test_writer_failure_before_publication(tmp_path: Path) -> None:
    destination = tmp_path / "run"

    def fail_writer(stage: Path) -> None:
        (stage / "design_results.json").write_text("{}", encoding="utf-8")
        msg = "injected writer failure"
        raise RuntimeError(msg)

    with pytest.raises(RuntimeError, match="injected"), staged_run(destination, "design") as stage:
        fail_writer(stage)
    assert not list(destination.iterdir())


def test_failed_rollback_preserves_marker_and_refuses_reuse(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    destination = tmp_path / "run"
    destination.mkdir()
    (destination / "unrelated.txt").write_text("keep", encoding="utf-8")
    link = os.link
    unlink = Path.unlink

    def fail_second(source: Path, target: Path) -> None:
        if target.name == "rating_curve.csv":
            msg = "injected publication failure"
            raise OSError(msg)
        link(source, target)

    def fail_cleanup(path: Path, missing_ok: bool = False) -> None:
        if path == destination / "rating_curve.json":
            msg = "injected rollback failure"
            raise OSError(msg)
        unlink(path, missing_ok=missing_ok)

    monkeypatch.setattr(os, "link", fail_second)
    monkeypatch.setattr(Path, "unlink", fail_cleanup)
    with pytest.raises(OSError, match="injected rollback failure"), staged_run(destination, "rating") as stage:
        _seal(stage, "rating", [])
    marker = destination / ".rating_publication_pending"
    assert marker.is_file()
    source = destination / "rating_curve.json"
    assert source.is_file()
    assert (destination / "unrelated.txt").read_text(encoding="utf-8") == "keep"
    assert not (destination / "rating_manifest.json").exists()
    with pytest.raises(ValueError, match="Interrupted or active"):
        export_run_audit_workbook(source, destination / "rating_audit.xlsx", "rating")
    with pytest.raises(FileExistsError), staged_run(destination, "rating"):
        pytest.fail("Interrupted run must not be overwritten.")


def test_interrupt_after_first_link_cannot_leave_legacy_scenario(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination = tmp_path / "run"
    destination.mkdir()
    (destination / "unrelated.txt").write_text("keep", encoding="utf-8")
    link = os.link

    def interrupt_after_link(source: Path, target: Path) -> None:
        link(source, target)
        raise KeyboardInterrupt

    monkeypatch.setattr(os, "link", interrupt_after_link)
    with pytest.raises(KeyboardInterrupt), staged_run(destination, "scenario") as stage:
        _seal(stage, "scenario", [])
    assert [path.name for path in destination.iterdir()] == ["unrelated.txt"]
    assert (destination / "unrelated.txt").read_text(encoding="utf-8") == "keep"
    monkeypatch.setattr(os, "link", link)
    with staged_run(destination, "scenario") as stage:
        _seal(stage, "scenario", [])
    assert (destination / "scenario_manifest.json").is_file()


def test_legacy_design_keeps_rejection_without_inventing_checks(tmp_path: Path) -> None:
    candidate = {
        "candidate": "A",
        "passed": False,
        "failures": [{"scenario": "Flood", "code": "criterion", "message": "Rounded rejection"}],
        "scenario_results": [],
    }
    _seal(tmp_path, "design", {"assessments": [candidate]})
    target = tmp_path / "audit.xlsx"
    export_run_audit_workbook(tmp_path / "design_results.json", target, "design")
    book = load_workbook(target, read_only=True)
    try:
        assert book["Candidate failures"]["D2"].value == "Rounded rejection"
        assert book["Criterion checks"].max_row == 1
        assert book["Candidate ranking"].max_row == 1
    finally:
        book.close()


def test_saved_percentiles_keep_distinct_population_counts(tmp_path: Path) -> None:
    summary = {
        "crossing": "C1",
        "scenario": "Q20",
        "alternative": "Option A",
        "eligible_count": 2,
        "metrics": [{"metric": "velocity", "unit": "m/s", "count": 1, "percentiles": [[37.5, 7.25]]}],
    }
    payload = {
        "summaries": [summary],
        "aggregation_policy": {"accepted_statuses": ["valid"]},
        "evaluations": [{"sample_id": i, "status": "valid"} for i in (1, 2)],
    }
    _seal(tmp_path, "uncertainty", payload)
    target = tmp_path / "audit.xlsx"
    export_run_audit_workbook(tmp_path / "uncertainty_results.json", target, "uncertainty")
    book = load_workbook(target, read_only=True)
    try:
        _, row = book["Percentiles"].values
        assert row == (1, "C1", "Q20", "Option A", 2, "velocity", "m/s", 1, 37.5, 7.25)
    finally:
        book.close()
