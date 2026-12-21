"""Portable I/O, provenance, comparison and safety checks."""

import csv
import json
from pathlib import Path

import pytest

from ryan_library.functions.hydrology.regional_flow.methods import INPUT_FIELDS
from ryan_library.orchestrators.hydrology.regional_flow_workflow import (
    RFFE_REVIEW_FIELDS,
    digest,
    read_catchments,
    rffe_request,
    run_workflow,
    safe_cell,
)

EXAMPLE = Path(__file__).parents[3] / "fixtures" / "regional-flow" / "synthetic_catchments.csv"


def rows(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def test_report_complete_and_no_overwrite(tmp_path: Path) -> None:
    original = digest(EXAMPLE)
    out = tmp_path / "review"
    counts = run_workflow(EXAMPLE, out)
    data = rows(out / "flow_comparison.csv")
    assert len(data) == 7 * 3 * 6
    assert sum(counts.values()) == len(data)
    for r in data:
        if r["status"] not in ("CALCULATED_REVIEW", "EXTRAPOLATED_REVIEW", "EXTERNAL_RESULT_REVIEW"):
            assert r["flow_m3s"] == ""
        else:
            assert float(r["flow_m3s"]) > 0
    assert {r["status"] for r in data if r["catchment_id"] == "NOT_PILBARA" and r["method"] != "ARR_RFFE"} == {
        "UNSUITABLE_REGION"
    }
    manifests = rows(out / "rffe_request_manifest.csv")
    assert len(manifests) == 7
    upstream = rows(out / "input_catchments.csv")[0]
    assert upstream["OutletX"] == "118.6"
    assert upstream["OutletY"] == "-22.4"
    assert upstream["CentroidY"] == "-22.5"
    records = json.loads((out / "calculation_records.json").read_text())
    assert len(records) == 14
    manifest = json.loads((out / "run_manifest.json").read_text())
    assert manifest["input_sha256"] == original
    assert manifest["rows"] == len(data)
    assert all(digest(out / name) == sha for name, sha in manifest["outputs"].items())
    with pytest.raises(FileExistsError):
        run_workflow(EXAMPLE, out)
    assert digest(EXAMPLE) == original


def test_rffe_reviewed_roundtrip_and_stale_request(tmp_path: Path) -> None:
    c = read_catchments(EXAMPLE)[0]
    _, key = rffe_request(c)
    import_file = tmp_path / "reviewed.csv"
    with import_file.open("w", newline="") as stream:
        csv.writer(stream).writerows(
            [RFFE_REVIEW_FIELDS, ("NODE", key, 1, 2000, 1000, 3000, "Synthetic test; no service")]
        )
    out = tmp_path / "review"
    run_workflow(EXAMPLE, out, rffe_results=import_file)
    result = next(
        r
        for r in rows(out / "flow_comparison.csv")
        if r["catchment_id"] == "NODE" and r["method"] == "ARR_RFFE" and r["aep_percent"] == "1"
    )
    assert result["status"] == "EXTERNAL_RESULT_REVIEW"
    assert result["flow_m3s"] == "2000.0"
    assert result["lower_m3s"] == "1000.0"
    import_file.write_text(import_file.read_text().replace(key, "incorrect"))
    with pytest.raises(ValueError, match="stale"):
        run_workflow(EXAMPLE, tmp_path / "stale", rffe_results=import_file)
    assert not (tmp_path / "stale").exists()


def test_invalid_input_table_does_not_create_output(tmp_path: Path) -> None:
    malformed = tmp_path / "bad.csv"
    malformed.write_text("catchment_id,area_km2\nA,1\n")
    with pytest.raises(ValueError, match="headers"):
        run_workflow(malformed, tmp_path / "out")
    assert not (tmp_path / "out").exists()


def test_duplicate_and_pathlike_ids(tmp_path: Path) -> None:
    sample = read_catchments(EXAMPLE)[0].values
    path = tmp_path / "ids.csv"
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list[str](INPUT_FIELDS))
        writer.writeheader()
        writer.writerows([sample, {**sample, "catchment_id": "node"}])
    with pytest.raises(ValueError, match="Duplicate"):
        read_catchments(path)
    path.write_text(path.read_text().replace("node,", "../node,"))
    with pytest.raises(ValueError, match="catchment_id"):
        read_catchments(path)


def test_spreadsheet_formula_protection() -> None:
    assert safe_cell("=CMD()") == "'=CMD()"
    assert safe_cell("-22.5") == "-22.5"
    assert safe_cell(-22.5) == -22.5


def test_blank_rffe_template_is_missing_not_zero(tmp_path: Path) -> None:
    out = tmp_path / "first"
    run_workflow(EXAMPLE, out)
    again = tmp_path / "again"
    counts = run_workflow(EXAMPLE, again, rffe_results=out / "rffe_review_template.csv")
    assert counts["RFFE_NOT_IMPORTED"] == 42


def test_rffe_invalid_interval_is_rejected(tmp_path: Path) -> None:
    c = read_catchments(EXAMPLE)[0]
    _, key = rffe_request(c)
    p = tmp_path / "reviewed.csv"
    with p.open("w", newline="") as stream:
        csv.writer(stream).writerows([RFFE_REVIEW_FIELDS, ("NODE", key, 1, 100, 200, 300, "Synthetic")])
    with pytest.raises(ValueError, match="interval"):
        run_workflow(EXAMPLE, tmp_path / "out", rffe_results=p)


@pytest.mark.parametrize("enriched", [False, True])
def test_held_geometry_never_requests_or_imports_rffe(tmp_path: Path, enriched: bool) -> None:
    original = read_catchments(EXAMPLE)[0]
    _, old_key = rffe_request(original)
    held: dict[str, str] = original.values.copy() if enriched else dict.fromkeys(INPUT_FIELDS, "")
    held.update(catchment_id="NODE", geometry_source="ENGINEERING HOLD; unresolved extent")
    source = tmp_path / "held.csv"
    with source.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list[str](INPUT_FIELDS))
        writer.writeheader()
        writer.writerow(held)
    out = tmp_path / "review"
    run_workflow(source, out, allow_extrapolation=True)
    results = rows(out / "flow_comparison.csv")
    assert len(results) == 18
    assert all(not row["flow_m3s"] and not row["request_id"] for row in results)
    assert all("unresolved extent" in row["reason"] for row in results)
    assert rows(out / "input_catchments.csv") == []
    assert rows(out / "rffe_review_template.csv") == []
    manifest = rows(out / "rffe_request_manifest.csv")
    assert manifest[0]["status"] == "UNAVAILABLE"
    assert not manifest[0]["request_id"]
    review = tmp_path / "old.csv"
    with review.open("w", newline="", encoding="utf-8") as stream:
        csv.writer(stream).writerows(
            [RFFE_REVIEW_FIELDS, ("NODE", old_key, 1, 2000, 1000, 3000, "Synthetic previous review")]
        )
    with pytest.raises(ValueError, match="stale"):
        run_workflow(source, tmp_path / "rejected", rffe_results=review)
    assert not (tmp_path / "rejected").exists()
