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
            "scenario": "Design",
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
        summary = list(book["Summary"].values)
        assert summary[1][1] == "'=unsafe"
        trace = list(book["Calculation Trace"].values)
        assert (1, "group_results[0].adopted_roughness_manning_n", 0.02) in trace
        assert len(list(book["References"].values)) == 2
        assert len(list(book["Reference Links"].values)) == 3
        assert ("saved_results_sha256", hashlib.sha256(source.read_bytes()).hexdigest()) in list(
            book["Run Metadata"].values
        )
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
