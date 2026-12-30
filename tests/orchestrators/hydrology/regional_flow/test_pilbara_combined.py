"""Synthetic reviewed-RFFE round trip through the actual integrated components."""

import csv
import json
import shutil
import subprocess
import sys
from importlib.util import find_spec
from pathlib import Path

import pytest

from ryan_library.functions.hydrology.regional_flow.methods import INPUT_FIELDS
from ryan_library.orchestrators.hydrology.regional_batch import project_rffe_points
from ryan_library.orchestrators.hydrology.regional_flow_workflow import digest, run_workflow, write_rows

FIXTURES = Path(__file__).parents[3] / "fixtures"


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def test_reviewed_rffe_and_held_catchment_through_parent(tmp_path: Path) -> None:
    for module in (
        "ryan_library.functions.hydrology.rffe_review",
        "ryan_library.functions.hydrology.regional_integration",
        "ryan_library.functions.hydrology.regional_flow_comparison",
        "ryan_library.functions.hydrology.regional_flow_reporting",
        "openpyxl",
    ):
        if find_spec(module) is None:
            pytest.skip(f"Pending combined component or dependency: {module}")
    fixture = FIXTURES / "rffe-review"
    geometry = read_csv(fixture / "handoff" / "catchments.csv")[0]
    ready: dict[str, str] = dict.fromkeys(INPUT_FIELDS, "")
    ready.update(geometry)
    ready.update(
        region="pilbara_typical",
        region_evidence="Synthetic assumed typical; no engineering approval",
        mainstream_length_km="26",
        eas_m_per_km="2",
        slope_method="equal_area_mainstream",
        slope_source="Synthetic whole-mainstream EAS",
    )
    held: dict[str, str] = dict.fromkeys(INPUT_FIELDS, "")
    held.update(catchment_id="HELD", geometry_source="ENGINEERING HOLD; synthetic unresolved extent")
    source = tmp_path / "catchments.csv"
    write_rows(source, INPUT_FIELDS, [ready, held])
    initial = tmp_path / "initial"
    run_workflow(source, initial)
    assert [row["Catchment"] for row in read_csv(initial / "input_catchments.csv")] == ["SYNTHETIC_A"]

    # Reuse the fabricated PR #31 capture with the exact current handoff hash.
    # No service requests, real catchments, or engineering acceptance.
    capture = tmp_path / "capture"
    shutil.copytree(fixture / "capture", capture)
    receipt_path = capture / "capture_receipts.csv"
    receipts = read_csv(receipt_path)
    receipts[0]["input_sha256"] = digest(initial / "input_catchments.csv")
    receipt_path.unlink()
    write_rows(receipt_path, receipts[0].keys(), receipts)
    review = tmp_path / "rffe_review"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "ryan_library.functions.hydrology.rffe_review",
            "review",
            "--handoff",
            str(initial),
            "--capture",
            str(capture),
            "--output",
            str(review),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    # PR #31 intentionally exits 2 for a mixed candidate/unavailable disposition.
    assert result.returncode == 2, result.stdout + result.stderr
    dispositions = {row["catchment_id"]: row for row in read_csv(review / "catchment_status.csv")}
    assert dispositions["SYNTHETIC_A"]["status"] == "REVIEW_CANDIDATE"
    assert dispositions["HELD"]["status"] == "INPUT_UNAVAILABLE"
    candidate = review / "rffe_review_candidate.csv"
    assert len(read_csv(candidate)) == 6

    # Explicit synthetic admission of the candidate; not real reviewer sign-off.
    config = tmp_path / "project.json"
    config.write_text(
        json.dumps(
            {
                "schema": "regional-project-v1",
                "project_id": "synthetic",
                "output_dir": "report",
                "reviewed_catchments": {
                    "path": str(source),
                    "sha256": digest(source),
                    "review_evidence": "Synthetic integration fixture only",
                },
                "reviewed_rffe": {
                    "path": str(candidate),
                    "sha256": digest(candidate),
                    "review_evidence": "Synthetic candidate admitted for software test only",
                },
                "rffp_comparison": True,
                "requested_method_families": ["pilbara", "rffe"],
            }
        ),
        encoding="utf-8",
    )
    subprocess.run(
        [sys.executable, "-m", "ryan_library.functions.hydrology.regional_integration", "--config", str(config)],
        check=True,
    )
    output = tmp_path / "report"
    native = read_csv(output / "native_run" / "flow_comparison.csv")
    assert len(native) == 36
    unavailable = [row for row in native if row["catchment_id"] == "HELD"]
    assert len(unavailable) == 18
    assert all(not row["flow_m3s"] and not row["request_id"] for row in unavailable)
    assert all("synthetic unresolved extent" in row["reason"] for row in unavailable)
    eligible = [row for row in native if row["catchment_id"] == "SYNTHETIC_A"]
    flavell = [row for row in eligible if row["method"] != "ARR_RFFE"]
    assert len(flavell) == 12
    assert all(row["status"] == "CALCULATED_REVIEW" and float(row["flow_m3s"]) > 0 for row in flavell)
    imported = [row for row in eligible if row["method"] == "ARR_RFFE"]
    assert [float(row["flow_m3s"]) for row in imported] == [10, 20, 30, 40, 50, 60]
    assert [float(row["lower_m3s"]) for row in imported] == [5, 10, 15, 20, 25, 30]
    assert [float(row["upper_m3s"]) for row in imported] == [20, 40, 60, 80, 100, 120]
    assert all(row["status"] == "EXTERNAL_RESULT_REVIEW" and not row["source_ari_years"] for row in imported)
    assert all("RAW_REPLAY_NOT_RUN" in row["source"] for row in imported)
    assert (output / "excel" / "regional_hydrology_consolidated.xlsx").is_file()
    common = json.loads((output / "common_results.json").read_text(encoding="utf-8"))
    assert len(common["records"]) == 36
    assert all(
        row["peak_flow_m3s"] is None and row["geometry_hold"]
        for row in common["records"]
        if row["catchment_id"] == "HELD"
    )
    assert (output / "integration_manifest.json").is_file()

    points = project_rffe_points(output)
    assert [point.aep_percent for point in points] == [50, 20, 10, 5, 2, 1]
    assert [point.flow_m3s for point in points] == [10, 20, 30, 40, 50, 60]
    assert all(point.catchment_id == "SYNTHETIC_A" for point in points)
    (output / "common_results.json").write_text("{}")
    with pytest.raises(ValueError, match="Project evidence mismatch"):
        project_rffe_points(output)
