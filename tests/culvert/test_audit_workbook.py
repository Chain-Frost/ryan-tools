"""Verify the shared Excel audit export preserves result identity and source links."""

import hashlib
import json
from pathlib import Path

import pytest
from openpyxl import load_workbook

from ryan_library.functions.culvert.audit_workbook import export_scenario_audit_workbook


def test_saved_scenario_workbook_references_and_no_overwrite(tmp_path: Path) -> None:
    source = tmp_path / "scenario_results.json"
    reference = {
        "source_id": "MRWA-CSP",
        "publication": "Design Procedure",
        "edition": "2026",
        "locator": "Table 2.2",
        "url": None,
        "applicability": "CSP",
        "notes": "",
    }
    records = [
        {
            "crossing": "=unsafe",
            "alternative": "001",
            "scenario": "#N/A",
            "discharge_m3s": 0.0,
            "group_results": [
                {"adopted_roughness_manning_n": 0.02, "roughness_source": reference},
                {"adopted_roughness_manning_n": 0.018, "roughness_source": reference},
            ],
        }
    ]
    source.write_text(json.dumps(records), encoding="utf-8")
    target = tmp_path / "audit.xlsx"
    assert export_scenario_audit_workbook(source, target) == target
    book = load_workbook(target, read_only=True)
    try:
        assert {
            "Summary",
            "Calculation Trace",
            "Reference Links",
            "References",
            "Run Metadata",
            "data-dictionary",
        } <= set(book.sheetnames)
        assert "Effective inputs" not in book.sheetnames
        summary = list(book["Summary"].values)
        assert summary[1][1:4] == ("=unsafe", "001", "#N/A")
        assert summary[1][4] is None
        assert summary[1][5] == 0.0
        assert [cell.data_type for cell in book["Summary"][2][1:4]] == ["s", "s", "s"]
        trace = list(book["Calculation Trace"].values)
        assert (1, "group_results[0].adopted_roughness_manning_n", 0.02) in trace
        assert len(list(book["References"].values)) == 2
        assert len(list(book["Reference Links"].values)) == 3
        metadata = {row[0]: row[1] for row in book["Run Metadata"].values}
        assert metadata["run_manifest_status"] == "legacy_standalone"
        assert metadata["saved_results_sha256"] == hashlib.sha256(source.read_bytes()).hexdigest()
        assert "run_manifest_sha256" not in metadata
    finally:
        book.close()
    manifest = source.with_name("scenario_manifest.json")
    manifest.write_text(json.dumps({"output_sha256": {source.name: "invalid"}}), encoding="utf-8")
    with pytest.raises(ValueError, match="do not match"):
        export_scenario_audit_workbook(source, tmp_path / "mismatch.xlsx")
    manifest.unlink()
    before = target.read_bytes()
    with pytest.raises(FileExistsError):
        export_scenario_audit_workbook(source, target)
    assert target.read_bytes() == before


def test_verified_project_notes_and_stale_inputs(tmp_path: Path) -> None:
    source = tmp_path / "scenario_results.json"
    source.write_text(
        json.dumps(
            [
                {
                    "crossing_definition": {"source": "Schedule"},
                    "scenario_notes": "Trial",
                    "discharge_m3s": 4.0,
                }
            ]
        )
    )
    outputs = {}
    for name in (
        "scenario_results.json",
        "scenario_results.md",
        "scenario_results.csv",
    ):
        member = tmp_path / name
        member.touch()
        outputs[name] = hashlib.sha256(member.read_bytes()).hexdigest()
    project = {
        "source": "Design brief",
        "notes": "Résumé",
        "name": "Road",
        "crossings": [{"name": "Base"}],
        "scenarios": [{"name": "Trial", "discharge_m3s": 4.0}],
        "alternatives": [
            {"name": "Option A", "source": "Drawing 001", "notes": "=Revision A", "crossing": {"name": "Base"}},
            {"name": "Option B", "crossing": {"name": "Base"}},
        ],
    }
    canonical = json.dumps(project, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    record = {
        "manifest_version": 1,
        "workflow": "scenario",
        "status": "outputs_written",
        "output_sha256": outputs,
        "effective_project": project,
        "effective_project_sha256": hashlib.sha256(canonical).hexdigest(),
        "execution": {"command": "compare", "event_reference_crossing": "Base"},
    }
    manifest = tmp_path / "scenario_manifest.json"
    manifest.write_text(json.dumps(record))
    book = load_workbook(export_scenario_audit_workbook(source, tmp_path / "audit.xlsx"), read_only=True)
    try:
        metadata = {row[0]: row[1] for row in book["Run Metadata"].values}
        assert metadata["run_manifest_status"] == "verified"
        assert metadata["run_manifest_sha256"] == hashlib.sha256(manifest.read_bytes()).hexdigest()
        assert metadata["effective_project_sha256"] == record["effective_project_sha256"]
        assert metadata["project_source"] == "Design brief"
        assert metadata["project_notes"] == "Résumé"
        effective = list(book["Effective inputs"].values)
        assert effective[0] == ("field", "value")
        fields = {row[0]: row[1] for row in effective[1:]}
        assert fields["execution.command"] == "compare"
        assert fields["execution.event_reference_crossing"] == "Base"
        assert fields["effective_project.crossings[0].name"] == "Base"
        assert fields["effective_project.scenarios[0].discharge_m3s"] == 4.0
        assert fields["effective_project.alternatives[0].source"] == "Drawing 001"
        assert fields["effective_project.alternatives[0].notes"] == "=Revision A"
        assert fields["effective_project.alternatives[1].name"] == "Option B"
        assert "effective_project.alternatives[1].source" not in fields
        assert "effective_project.alternatives[1].notes" not in fields
        inputs = list(book["Inputs"].values)
        assert (1, "crossing_definition.source", "Schedule") in inputs
        assert (1, "scenario_notes", "Trial") in inputs
        assert (1, "discharge_m3s", 4.0) in inputs
    finally:
        book.close()
    project["notes"] = "Edited"
    manifest.write_text(json.dumps(record))
    with pytest.raises(ValueError, match="Effective project"):
        export_scenario_audit_workbook(source, tmp_path / "changed.xlsx")
    assert not (tmp_path / "changed.xlsx").exists()


@pytest.mark.filterwarnings("ignore:Cell contents too long, truncated to 32767 characters:UserWarning")
def test_audit_workbook_rejects_truncated_text_before_publication(
    tmp_path: Path,
) -> None:
    source = tmp_path / "scenario_results.json"
    source.write_text(json.dumps([{"crossing": "x" * 32768}]), encoding="utf-8")
    target = tmp_path / "audit.xlsx"
    with pytest.raises(ValueError, match="Saved audit cell differs"):
        export_scenario_audit_workbook(source, target)
    assert not target.exists()
