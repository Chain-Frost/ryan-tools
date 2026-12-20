"""Independent synthetic interchange and failure tests; no network or confidential inputs."""

import csv
import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from ryan_library.functions.hydrology.rffe_review import review

FIXTURE = Path(__file__).parents[3] / "fixtures" / "rffe-review"
KEY = "2ae1719ee498853e6ab4b23d0738cabc98e355d6d9a8820a70d96f68dcbb7c67"
EXPECTED = [
    (50, 10, 5, 20),
    (20, 20, 10, 40),
    (10, 30, 15, 60),
    (5, 40, 20, 80),
    (2, 50, 25, 100),
    (1, 60, 30, 120),
]


def rows(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def write(path: Path, data: list[dict[str, str]], fields: tuple[str, ...] = ()) -> None:
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields or tuple(data[0]))
        writer.writeheader()
        writer.writerows(data)


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def receipt(capture: Path, **overrides: str) -> None:
    path = capture / "capture_receipts.csv"
    data = rows(path)
    write(path, [{**data[0], **overrides}])


@pytest.fixture
def case(tmp_path: Path) -> tuple[Path, Path, Path]:
    handoff, capture, output = (tmp_path / name for name in ("handoff", "capture", "out"))
    shutil.copytree(FIXTURE / "handoff", handoff)
    shutil.copytree(FIXTURE / "capture", capture)
    return handoff, capture, output


def expect(case: tuple[Path, Path, Path], status: str) -> dict[str, str]:
    handoff, capture, output = case
    assert review.run_review(handoff, capture, output) == {status: 1}
    if status != "REVIEW_CANDIDATE":
        assert rows(output / "rffe_review_candidate.csv") == []
    return rows(output / "catchment_status.csv")[0]


def native_change(capture: Path, data: list[dict[str, str]]) -> None:
    path = capture / "rffe_results.csv"
    fields = tuple(rows(path)[0])
    write(path, data, fields)
    receipt(capture, native_sha256=sha(path))


def test_full_output_and_provenance(case: tuple[Path, Path, Path]) -> None:
    handoff, capture, output = case
    assert review.check_handoff(handoff) == 1
    original_sha = sha(handoff / "input_catchments.csv")
    status = expect(case, "REVIEW_CANDIDATE")
    assert "RAW_REPLAY_NOT_RUN" in status["warnings"]
    result = rows(output / "rffe_review_candidate.csv")
    assert tuple(result[0]) == review.REVIEW_FIELDS
    assert all(r["request_id"] == KEY for r in result)
    assert [
        (int(r["aep_percent"]), float(r["flow_m3s"]), float(r["lower_m3s"]), float(r["upper_m3s"])) for r in result
    ] == EXPECTED
    assert all("SYNTHETIC UNAPPROVED CANDIDATE" in r["source"] for r in result)
    manifest = json.loads((output / "review_manifest.json").read_text())
    assert manifest["candidate_rows"] == 6
    assert manifest["ryan_replay_version"] is None
    assert all(sha(output / name) == value for name, value in manifest["outputs"].items())
    assert (output / "capture/SYNTHETIC_A_rffe.txt").read_bytes() == (capture / "SYNTHETIC_A_rffe.txt").read_bytes()
    with pytest.raises(FileExistsError):
        review.run_review(handoff, capture, output)
    assert sha(handoff / "input_catchments.csv") == original_sha


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("AreaKm2", "0"),
        ("AreaKm2", "nan"),
        ("AreaKm2", "-1"),
        ("OutletX", "-23.4"),
        ("OutletY", "118.6"),
        ("CentroidY", "23.5"),
        ("CentroidX", "785100"),
        ("Catchment", "../escape"),
        ("Catchment", "CON.txt"),
    ],
)
def test_bad_request(field: str, value: str) -> None:
    row = rows(FIXTURE / "handoff/input_catchments.csv")[0]
    with pytest.raises(ValueError):
        review.request_from_row({**row, field: value})


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("coordinate_crs", "EPSG:7851"),
        ("geometry_source", ""),
        ("centroid_lat_deg", "-23.6"),
    ],
)
def test_geometry_guard(case: tuple[Path, Path, Path], field: str, value: str) -> None:
    handoff, capture, output = case
    p = handoff / "catchments.csv"
    write(p, [{**rows(p)[0], field: value}])
    with pytest.raises(ValueError, match="geometry"):
        review.run_review(handoff, capture, output)
    assert not output.exists()


def test_stale_handoff(case: tuple[Path, Path, Path]) -> None:
    handoff, capture, output = case
    p = handoff / "input_catchments.csv"
    write(p, [{**rows(p)[0], "AreaKm2": "121"}])
    with pytest.raises(ValueError, match="stale"):
        review.run_review(handoff, capture, output)
    assert not output.exists()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("request_id", "other"),
        ("input_sha256", "other"),
        ("native_sha256", "other"),
        ("raw_sha256", "other"),
        ("retrieved_utc", "2020-01-01T00:00:00"),
        ("retrieved_utc", "2020-01-01T00:00:00+08:00"),
        ("model_version", ""),
        ("service_url", "http://rffe.arr-software.org"),
        ("http_status", "403"),
        ("client_commit", "other"),
        ("approval_reference", ""),
        ("service_warnings", ""),
        ("source_kind", "authorized_reference"),
        ("submitted_payload_sha256", "other"),
        ("submission_evidence", ""),
    ],
)
def test_unverified_receipts(case: tuple[Path, Path, Path], field: str, value: str) -> None:
    receipt(case[1], **{field: value})
    expect(case, "UNVERIFIED_EVIDENCE")


@pytest.mark.parametrize("outcome", ["timeout", "http_error", "unexpected_response", "no_response"])
def test_failed_capture_preserved(case: tuple[Path, Path, Path], outcome: str) -> None:
    receipt(case[1], outcome=outcome, detail="Synthetic failure", http_status="")
    status = expect(case, "RETRIEVAL_FAILED")
    assert outcome in status["reason"]
    assert "UNEXPECTED_NATIVE_ROWS_ON_FAILURE" in status["warnings"]
    assert (case[2] / "capture/SYNTHETIC_A_rffe.txt").exists()


def test_missing_receipt(case: tuple[Path, Path, Path]) -> None:
    (case[1] / "capture_receipts.csv").unlink()
    expect(case, "MISSING_RECEIPT")


def test_missing_native(case: tuple[Path, Path, Path]) -> None:
    (case[1] / "rffe_results.csv").unlink()
    receipt(case[1], native_sha256="")
    expect(case, "MISSING_NATIVE_RESULTS")


def test_missing_raw(case: tuple[Path, Path, Path]) -> None:
    (case[1] / "SYNTHETIC_A_rffe.txt").unlink()
    receipt(case[1], raw_sha256="")
    expect(case, "MISSING_RAW_RESPONSE")


def test_wrong_raw_format(case: tuple[Path, Path, Path]) -> None:
    raw = case[1] / "SYNTHETIC_A_rffe.txt"
    raw.write_text("<html>service is down</html>")
    receipt(case[1], raw_sha256=sha(raw))
    expect(case, "INVALID_RESPONSE")


@pytest.mark.parametrize("count", [0, 1, 5])
def test_incomplete(case: tuple[Path, Path, Path], count: int) -> None:
    capture = case[1]
    native_change(capture, rows(capture / "rffe_results.csv")[:count])
    status = expect(case, "INCOMPLETE_RESPONSE")
    assert int(status["events"]) == count


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("synthetic_aep", "0.5"),
        ("synthetic_aep", "50.0001"),
        ("synthetic_aep", "20"),
        ("synthetic_flow", "0"),
        ("synthetic_flow", "nan"),
        ("synthetic_flow", "inf"),
        ("synthetic_lower", ""),
        ("synthetic_lower", "11"),
        ("synthetic_upper", "9"),
        ("synthetic_upper", "0"),
        ("synthetic_flow", "35"),  # outside interval
    ],
)
def test_bad_events(case: tuple[Path, Path, Path], field: str, value: str) -> None:
    capture = case[1]
    data = rows(capture / "rffe_results.csv")
    data[0][field] = value
    native_change(capture, data)
    expect(case, "INVALID_RESPONSE")


def test_nonmonotonic_flow(case: tuple[Path, Path, Path]) -> None:
    capture = case[1]
    data = rows(capture / "rffe_results.csv")
    data[1].update(synthetic_flow="8", synthetic_lower="4")
    native_change(capture, data)
    assert "decrease" in expect(case, "INVALID_RESPONSE")["reason"]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("flow_unit", "L/s"),
        ("aep_unit", "fraction"),
        ("confidence_level_percent", "95"),
        ("flow_column", "renamed"),
        ("id_column", "synthetic_aep"),
        ("model_version", "other"),
    ],
)
def test_schema_changes(case: tuple[Path, Path, Path], field: str, value: str) -> None:
    schema = case[1] / "response_schema.csv"
    write(schema, [{**rows(schema)[0], field: value}])
    expect(case, "SCHEMA_ERROR")


def test_unknown_native_catchment(case: tuple[Path, Path, Path]) -> None:
    capture = case[1]
    data = rows(capture / "rffe_results.csv")
    data[0]["Catchment"] = "OTHER"
    native_change(capture, data)
    expect(case, "SCHEMA_ERROR")


@pytest.mark.parametrize(
    ("changes", "status", "warning"),
    [
        ({"urban_percent": "10"}, "REVIEW_CANDIDATE", ""),
        ({"urban_percent": "10.01"}, "UNSUITABLE", ""),
        ({"significantly_modified": "yes"}, "UNSUITABLE", ""),
        ({"significantly_modified": "unknown"}, "APPLICABILITY_UNVERIFIED", ""),
        ({"nearest_gauge_km": ""}, "APPLICABILITY_UNVERIFIED", ""),
        ({"nearest_gauge_km": "300.1"}, "REVIEW_CANDIDATE", "LOW_ACCURACY_GAUGE_DISTANCE"),
        ({"nearest_gauge_km": "300"}, "REVIEW_CANDIDATE", ""),
        ({"region_class": "arid"}, "REVIEW_CANDIDATE", "LOW_ACCURACY_ARID"),
        ({"region_class": "fringe"}, "REVIEW_CANDIDATE", "FRINGE_INTERPOLATION_REVIEW"),
        ({"atypical": "yes"}, "REVIEW_CANDIDATE", "ATYPICAL_CATCHMENT_REVIEW"),
        ({"service_warnings": "Synthetic service warning"}, "REVIEW_CANDIDATE", "Synthetic service warning"),
    ],
)
def test_applicability(case: tuple[Path, Path, Path], changes: dict[str, str], status: str, warning: str) -> None:
    receipt(case[1], **changes)
    result = expect(case, status)
    assert warning in result["warnings"]


@pytest.mark.parametrize(("area", "warn"), [(0.49, True), (0.5, False), (1000, False), (1000.01, True)])
def test_area_threshold(area: float, warn: bool) -> None:
    source = rows(FIXTURE / "handoff/input_catchments.csv")[0]
    req = review.request_from_row({**source, "AreaKm2": str(area)})
    status, warnings = review.applicability(req, rows(FIXTURE / "capture/capture_receipts.csv")[0])
    assert status == "REVIEW_CANDIDATE"
    assert ("LOW_ACCURACY_AREA" in warnings) == warn


def test_managed_parser(case: tuple[Path, Path, Path]) -> None:
    handoff, capture, output = case
    assert review.run_review(handoff, capture, output, replay_raw=True) == {"REVIEW_CANDIDATE": 1}
    assert "RAW_REPLAY_NOT_RUN" not in rows(output / "catchment_status.csv")[0]["warnings"]
    shutil.rmtree(output)
    native = rows(capture / "rffe_results.csv")
    native[0]["synthetic_flow"] = "11"
    native_change(capture, native)
    assert review.run_review(handoff, capture, output, replay_raw=True) == {"INVALID_RESPONSE": 1}
    assert "disagrees" in rows(output / "catchment_status.csv")[0]["reason"]


def test_prepare_capture_templates(case: tuple[Path, Path, Path]) -> None:
    handoff, _, output = case
    assert review.prepare_capture(handoff, output) == 1
    assert (output / "input_catchments.csv").read_bytes() == (handoff / "input_catchments.csv").read_bytes()
    prepared = json.loads((output / "prepared_requests.json").read_text())
    assert prepared["requests"][0]["expected_payload"] == {
        "catchment_name": "SYNTHETIC_A",
        "area": "120.0",
        "lono": "118.6",
        "lato": "-23.4",
        "lonc": "118.5",
        "latc": "-23.5",
    }
    row = rows(output / "capture_receipts_template.csv")[0]
    assert row["request_id"] == KEY
    assert row["submitted_payload_sha256"] == ""
    assert row["outcome"] == ""
    schema = rows(output / "response_schema_template.csv")[0]
    assert schema["aep_unit"] == "rffe_2016_v1_reciprocal_label"
    assert schema["model_version"] == "RFFE Model 2016 v1"
    assert schema["schema_evidence"] == ""
    with pytest.raises(FileExistsError):
        review.prepare_capture(handoff, output)


def test_unavailable_input(case: tuple[Path, Path, Path]) -> None:
    handoff, capture, output = case
    path = handoff / "rffe_request_manifest.csv"
    write(path, [{**rows(path)[0], "status": "UNAVAILABLE", "reason": "Synthetic bad geometry", "request_id": ""}])
    write(handoff / "input_catchments.csv", [], review.REQUEST_FIELDS)
    (capture / "capture_receipts.csv").unlink()
    (capture / "rffe_results.csv").unlink()
    assert review.run_review(handoff, capture, output) == {"INPUT_UNAVAILABLE": 1}
    assert rows(output / "rffe_review_candidate.csv") == []


@pytest.mark.parametrize("native_schema", [False, True])
def test_actual_pr5_optional(tmp_path: Path, native_schema: bool) -> None:
    """Execute the real pinned PR #5 CLI in a separate source environment, not a copied implementation."""
    source = os.environ.get("REGIONAL_FLOW_PR5_SRC")
    if not source:
        pytest.skip("Provide separate approved PR #5 source directory for interop replay")
    src = Path(source).absolute()
    original = rows(src.parent / "tests/fixtures/regional-flow/synthetic_catchments.csv")[0]
    project = tmp_path / "synthetic_inputs.csv"
    row = dict.fromkeys(original, "")
    row.update(
        catchment_id="SYNTHETIC_A",
        region="other",
        region_evidence="Synthetic negative control",
        area_km2="120",
        centroid_lat_deg="-23.5",
        centroid_lon_deg="118.5",
        outlet_lat_deg="-23.4",
        outlet_lon_deg="118.6",
        coordinate_crs="EPSG:4326",
        geometry_source="Synthetic only, not GIS",
    )
    write(project, [row])
    env = {**os.environ, "PYTHONPATH": str(src)}
    command = [sys.executable, "-m", "improvement_opportunities.regional_flow", "--inputs", str(project)]
    handoff = tmp_path / "handoff"
    subprocess.run([*command, "--output", str(handoff)], check=True, env=env, capture_output=True)
    capture = tmp_path / "capture"
    shutil.copytree(FIXTURE / "capture", capture)
    if native_schema:
        native_2016_capture(capture)
    receipt(capture, input_sha256=sha(handoff / "input_catchments.csv"))
    output = tmp_path / "review"
    assert review.run_review(handoff, capture, output, replay_raw=True) == {"REVIEW_CANDIDATE": 1}
    imported = tmp_path / "imported"
    subprocess.run(
        [*command, "--output", str(imported), "--rffe-results", str(output / "rffe_review_candidate.csv")],
        check=True,
        env=env,
        capture_output=True,
    )
    events = [r for r in rows(imported / "flow_comparison.csv") if r["method"] == "ARR_RFFE"]
    assert all(r["status"] == "EXTERNAL_RESULT_REVIEW" for r in events)
    assert [
        (int(r["aep_percent"]), float(r["flow_m3s"]), float(r["lower_m3s"]), float(r["upper_m3s"])) for r in events
    ] == EXPECTED


def native_2016_capture(capture: Path) -> None:
    """Fabricate flow values with the observed field names and native event encoding."""
    native = [
        {
            "aep": str(label),
            "upper_limit": str(upper),
            "lower_limit": str(lower),
            "flow": str(flow),
        }
        for label, (_, flow, lower, upper) in zip((2, 5, 10, 20, 50, 100), EXPECTED, strict=True)
    ]
    path = capture / "rffe_results.csv"
    write(path, [{**row, "Catchment": "SYNTHETIC_A"} for row in native])
    raw = capture / "SYNTHETIC_A_rffe.txt"
    raw.write_text(f"<html><script>var results = {native!r}; var allCatchmentResults = [];</script></html>")
    write(
        capture / "response_schema.csv",
        [
            {
                "native_headers": "aep|upper_limit|lower_limit|flow|Catchment",
                "id_column": "Catchment",
                "aep_column": "aep",
                "flow_column": "flow",
                "lower_column": "lower_limit",
                "upper_column": "upper_limit",
                "aep_unit": "rffe_2016_v1_reciprocal_label",
                "flow_unit": "m3/s",
                "confidence_level_percent": "90",
                "model_version": "RFFE Model 2016 v1",
                "schema_evidence": "Synthetic data, independently observed native event encoding",
            }
        ],
    )
    receipt(capture, native_sha256=sha(path), raw_sha256=sha(raw), model_version="RFFE Model 2016 v1")


@pytest.mark.parametrize("replay", [False, True])
def test_observed_2016_schema(case: tuple[Path, Path, Path], replay: bool) -> None:
    handoff, capture, output = case
    native_2016_capture(capture)
    assert review.run_review(handoff, capture, output, replay_raw=replay) == {"REVIEW_CANDIDATE": 1}
    data = rows(output / "rffe_review_candidate.csv")
    assert [
        (int(r["aep_percent"]), float(r["flow_m3s"]), float(r["lower_m3s"]), float(r["upper_m3s"])) for r in data
    ] == EXPECTED
    assert all("event_encoding=rffe_2016_v1_reciprocal_label" in row["source"] for row in data)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("aep_unit", "percent"),
        ("model_version", "RFFE Model 2021"),
        ("aep_column", "flow"),
        ("native_headers", "aep|upper_limit|lower_limit|flow|Catchment|extra"),
        ("lower_column", "upper_limit"),
    ],
)
def test_2016_schema_shift(case: tuple[Path, Path, Path], field: str, value: str) -> None:
    capture = case[1]
    native_2016_capture(capture)
    schema = capture / "response_schema.csv"
    write(schema, [{**rows(schema)[0], field: value}])
    expect(case, "SCHEMA_ERROR")


@pytest.mark.parametrize("label", ["1", "3", "2.5", "0.5", "nan", "50", "1000"])
def test_wrong_or_duplicate_2016_native_label(case: tuple[Path, Path, Path], label: str) -> None:
    capture = case[1]
    native_2016_capture(capture)
    data = rows(capture / "rffe_results.csv")
    data[0]["aep"] = label
    native_change(capture, data)
    expect(case, "INVALID_RESPONSE")


def test_2016_incomplete_native_result(case: tuple[Path, Path, Path]) -> None:
    capture = case[1]
    native_2016_capture(capture)
    native_change(capture, rows(capture / "rffe_results.csv")[:-1])
    status = expect(case, "INCOMPLETE_RESPONSE")
    assert status["reason"] == "Missing AEP percent: 1"


def test_2016_unknown_model_real_receipt(case: tuple[Path, Path, Path]) -> None:
    capture = case[1]
    native_2016_capture(capture)
    # Deliberately false real-capture claim to test rejection; no actual service record.
    receipt(capture, source_kind="authorized_reference", model_version="RFFE Model 2021")
    expect(case, "UNVERIFIED_EVIDENCE")


def test_2016_non_synthetic_requires_replay(case: tuple[Path, Path, Path]) -> None:
    capture = case[1]
    native_2016_capture(capture)
    # Exercise the non-synthetic receipt gate using entirely fabricated data.
    receipt(capture, source_kind="authorized_reference")
    status = expect(case, "UNVERIFIED_EVIDENCE")
    assert "require raw replay" in status["reason"]


def test_raw_replay_schema_shift(case: tuple[Path, Path, Path]) -> None:
    handoff, capture, output = case
    native_2016_capture(capture)
    raw = capture / "SYNTHETIC_A_rffe.txt"
    raw.write_text(raw.read_text().replace("'aep':", "'new_service_field': 'unknown', 'aep':"))
    receipt(capture, raw_sha256=sha(raw))
    assert review.run_review(handoff, capture, output, replay_raw=True) == {"INVALID_RESPONSE": 1}
    assert "columns disagree" in rows(output / "catchment_status.csv")[0]["reason"]


def test_real_receipt_blocked_even_with_matching_replay(case: tuple[Path, Path, Path]) -> None:
    handoff, capture, output = case
    native_2016_capture(capture)
    receipt(capture, source_kind="authorized_reference")
    assert review.run_review(handoff, capture, output, replay_raw=True) == {"UNVERIFIED_EVIDENCE": 1}
    assert rows(output / "rffe_review_candidate.csv") == []
    assert "HTTP client" in rows(output / "catchment_status.csv")[0]["reason"]
