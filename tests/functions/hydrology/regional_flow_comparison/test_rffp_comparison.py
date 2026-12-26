"""Synthetic, hand-derived selection checks; no project data or regional regressions."""

import csv
import hashlib
import json
from collections import Counter
from collections.abc import Callable
from math import exp
from pathlib import Path

import pytest

from ryan_library.functions.hydrology.regional_flow_comparison.comparison import (
    ARIS,
    CONVENTION,
    METHODS,
    QA,
    REVIEW,
    SOURCE,
    SOURCE_FILES,
    UNAVAILABLE,
    run_comparison,
)
from ryan_library.functions.hydrology.regional_schema import FLOW_FIELDS

# Literal independent event values: both curves increase; a switch in controller, exact tie,
# and a near tie that rounds to the same integer are intentional.
VALUES = ((10.0, 20.0, 30.0, 40.0, 50.01, 70.0), (12.0, 18.0, 30.0, 39.0, 50.02, 80.0))
EXPECTED = (12.0, 20.0, 30.0, 40.0, 50.02, 80.0)
CONTROLLERS = (METHODS[1], METHODS[0], "BOTH", METHODS[0], METHODS[1], METHODS[1])


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def dump(path: Path, value: object) -> None:
    path.write_text(json.dumps(value), encoding="utf-8")


def csv_write(path: Path, rows: list[dict[str, str]], fields: tuple[str, ...]) -> None:
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def csv_read(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def seal(source: Path) -> None:
    rows = csv_read(source / "flow_comparison.csv")
    dump(
        source / "run_manifest.json",
        {
            "workflow_version": "0.1.0-review",
            "source_reference": SOURCE,
            "engineering_status": "experimental; no design acceptance",
            "allow_extrapolation": False,
            "input_sha256": sha(source / "catchments.csv"),
            "catchments": 1,
            "rows": len(rows),
            "status_counts": dict(Counter(row["status"] for row in rows)),
            "outputs": {name: sha(source / name) for name in SOURCE_FILES},
        },
    )


@pytest.fixture
def source(tmp_path: Path) -> Path:
    source = tmp_path / "run"
    source.mkdir()
    inputs = {"catchment_id": "SyntheticA", "region": "pilbara_typical"}
    csv_write(source / "catchments.csv", [inputs], tuple(inputs))
    rows: list[dict[str, str]] = []
    records: list[dict[str, object]] = []
    for method, values in zip(METHODS, VALUES, strict=True):
        warnings = ["synthetic review warning"]
        for ari, value in zip(ARIS, values, strict=True):
            row = dict.fromkeys(FLOW_FIELDS, "")
            row.update(
                catchment_id="SyntheticA",
                method=method,
                source_ari_years=str(ari),
                nominal_aep_percent=str(100 // ari),
                aep_percent=str(100 * (1 - exp(-1 / ari))),
                aep_convention=CONVENTION,
                flow_m3s=str(value),
                status="CALCULATED_REVIEW",
                warnings=warnings[0],
                source=SOURCE,
            )
            rows.append(row)
        records.append(
            {
                "catchment_id": "SyntheticA",
                "method": method,
                "input": inputs,
                "status": "CALCULATED_REVIEW",
                "reason": "",
                "source": SOURCE,
                "warnings": warnings,
                "blocked_events": {},
                "flows_m3s_by_ari": dict(zip(map(str, ARIS), values, strict=True)),
            }
        )
    rffe = dict.fromkeys(FLOW_FIELDS, "")
    rffe.update(catchment_id="SyntheticA", method="ARR_RFFE", status="EXTERNAL_RESULT_REVIEW", flow_m3s="999999")
    rows.append(rffe)
    csv_write(source / "flow_comparison.csv", rows, FLOW_FIELDS)
    dump(source / "calculation_records.json", records)
    for name in SOURCE_FILES[3:]:
        (source / name).write_text("synthetic placeholder; not consumed", encoding="utf-8")
    seal(source)
    return source


def change_rows(source: Path, edit: Callable[[list[dict[str, str]]], None]) -> None:
    rows = csv_read(source / "flow_comparison.csv")
    edit(rows)
    csv_write(source / "flow_comparison.csv", rows, FLOW_FIELDS)
    seal(source)


def test_max_controller_tie_precision_and_trace(source: Path, tmp_path: Path) -> None:
    before = {p.name: sha(p) for p in source.iterdir()}
    output = tmp_path / "out"
    assert run_comparison(source, output) == {REVIEW: 6}
    rows = csv_read(output / "pilbara_rffp_comparison.csv")
    assert tuple(float(row["combined_flow_m3s"]) for row in rows) == EXPECTED
    assert tuple(row["controlling_method"] for row in rows) == CONTROLLERS
    assert all(row["engineering_status"] == QA and row["warnings_2000"] == "synthetic review warning" for row in rows)
    assert all(row["source_manifest_sha256"] == before["run_manifest.json"] for row in rows)
    assert [(int(r["source_row_2000"]), int(r["source_row_2006"])) for r in rows] == [(i, i + 6) for i in range(1, 7)]
    assert before == {p.name: sha(p) for p in source.iterdir()}
    replica = tmp_path / "replica"
    run_comparison(source, replica)
    assert {p.name: sha(p) for p in output.iterdir()} == {p.name: sha(p) for p in replica.iterdir()}


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("flow_m3s", "", "INVALID_CHILD_FLOW"),
        ("flow_m3s", "nan", "INVALID_CHILD_FLOW"),
        ("flow_m3s", "inf", "INVALID_CHILD_FLOW"),
        ("flow_m3s", "0", "INVALID_CHILD_FLOW"),
        ("flow_m3s", "-1", "INVALID_CHILD_FLOW"),
        ("flow_m3s", "999", "INCONSISTENT_TRACE_FLOW"),
        ("status", "OUTSIDE_SAMPLE", "CHILD_STATUS_OUTSIDE_SAMPLE"),
        ("status", "EXTRAPOLATED_REVIEW", "CHILD_STATUS_EXTRAPOLATED_REVIEW"),
        ("status", "MISSING_INPUT", "CHILD_STATUS_MISSING_INPUT"),
        ("warnings", "OUTSIDE_SAMPLE: extrapolation", "CHILD_REASON_OR_EXTRAPOLATION_WARNING"),
        ("aep_percent", "50", "INCOMPATIBLE_EVENT_OR_SOURCE"),
        ("nominal_aep_percent", "20", "INCOMPATIBLE_EVENT_OR_SOURCE"),
        ("aep_convention", "annual probability reported by RFFE reviewer", "INCOMPATIBLE_EVENT_OR_SOURCE"),
        ("source", "unverified source", "INCOMPATIBLE_EVENT_OR_SOURCE"),
        ("warnings", "different warning", "INCONSISTENT_TRACE_WARNINGS"),
        ("aep_percent", "39.34693402873666", "CHILD_ANNUAL_AEP_MISMATCH"),
    ],
)
def test_unavailable_child(source: Path, tmp_path: Path, field: str, value: str, reason: str) -> None:
    change_rows(source, lambda rows: rows[6].update({field: value}))
    output = tmp_path / "out"
    assert run_comparison(source, output) == {UNAVAILABLE: 1, REVIEW: 5}
    row = csv_read(output / "pilbara_rffp_comparison.csv")[0]
    assert row["comparison_status"] == UNAVAILABLE
    assert row["combined_flow_m3s"] == row["controlling_method"] == ""
    assert reason in row["reason"]
    assert row["flow_2000_m3s"] == "10.0"


def test_missing_child(source: Path, tmp_path: Path) -> None:
    def remove(rows: list[dict[str, str]]) -> None:
        del rows[6]

    change_rows(source, remove)
    output = tmp_path / "out"
    assert run_comparison(source, output) == {UNAVAILABLE: 1, REVIEW: 5}
    assert "MISSING_CHILD" in csv_read(output / "pilbara_rffp_comparison.csv")[0]["reason"]


def test_duplicate_or_foreign_identity(source: Path, tmp_path: Path) -> None:
    change_rows(source, lambda rows: rows.append(rows[0].copy()))
    with pytest.raises(ValueError, match="duplicate source flow key"):
        run_comparison(source, tmp_path / "out")
    change_rows(source, lambda rows: rows[-1].update(catchment_id="Other"))
    with pytest.raises(ValueError, match="unknown catchment"):
        run_comparison(source, tmp_path / "out")
    assert not (tmp_path / "out").exists()


def test_manifest_detects_mixed_run_or_tampering(source: Path, tmp_path: Path) -> None:
    path = source / "flow_comparison.csv"
    path.write_bytes(path.read_bytes() + b"\n")
    with pytest.raises(ValueError, match="manifest hash mismatch"):
        run_comparison(source, tmp_path / "out")
    assert not (tmp_path / "out").exists()


def test_inconsistent_snapshot(source: Path, tmp_path: Path) -> None:
    csv_write(
        source / "catchments.csv", [{"catchment_id": "SyntheticA", "region": "other"}], ("catchment_id", "region")
    )
    seal(source)
    with pytest.raises(ValueError, match="calculation input differs"):
        run_comparison(source, tmp_path / "out")


def test_no_overwrite_or_source_nested_output(source: Path, tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="outside the source run"):
        run_comparison(source, source / "child")
    output = tmp_path / "out"
    output.mkdir()
    marker = output / "marker"
    marker.write_text("preserve", encoding="utf-8")
    with pytest.raises(FileExistsError):
        run_comparison(source, output)
    assert marker.read_text(encoding="utf-8") == "preserve"


def test_csv_formula_injection_blocked(source: Path, tmp_path: Path) -> None:
    change_rows(source, lambda rows: rows[6].update(warnings="=1+1"))
    output = tmp_path / "out"
    run_comparison(source, output)
    row = csv_read(output / "pilbara_rffp_comparison.csv")[0]
    assert row["warnings_2006"] == "'=1+1"
    assert row["combined_flow_m3s"] == ""


def test_manifest_count_failure(source: Path, tmp_path: Path) -> None:
    manifest: dict[str, object] = json.loads((source / "run_manifest.json").read_text(encoding="utf-8"))
    manifest["rows"] = 99
    dump(source / "run_manifest.json", manifest)
    with pytest.raises(ValueError, match="row/status count"):
        run_comparison(source, tmp_path / "out")


def test_missing_trace(source: Path, tmp_path: Path) -> None:
    records: list[dict[str, object]] = json.loads((source / "calculation_records.json").read_text(encoding="utf-8"))
    dump(source / "calculation_records.json", records[:1])
    seal(source)
    output = tmp_path / "out"
    assert run_comparison(source, output) == {UNAVAILABLE: 6}
    assert all("MISSING_OR_INCONSISTENT_TRACE" in r["reason"] for r in csv_read(output / "pilbara_rffp_comparison.csv"))


def test_nonmonotonic_warning_never_repairs_values(source: Path, tmp_path: Path) -> None:
    records: list[dict[str, object]] = json.loads((source / "calculation_records.json").read_text(encoding="utf-8"))
    flows = dict(zip(map(str, ARIS), VALUES[0], strict=True))
    flows["2"] = 100.0
    records[0]["flows_m3s_by_ari"] = flows
    dump(source / "calculation_records.json", records)
    change_rows(source, lambda rows: rows[0].update(flow_m3s="100"))
    output = tmp_path / "out"
    run_comparison(source, output)
    rows = csv_read(output / "pilbara_rffp_comparison.csv")
    assert rows[0]["combined_flow_m3s"] == "100.0"
    assert rows[1]["combined_flow_m3s"] == "20.0"
    assert all("NONMONOTONIC_CURVE: combined_flow_m3s" in row["comparison_warnings"] for row in rows)


def test_qa_hold_warning_preserved(source: Path, tmp_path: Path) -> None:
    records: list[dict[str, object]] = json.loads((source / "calculation_records.json").read_text(encoding="utf-8"))
    records[0]["warnings"] = ["ENGINEERING_HOLD: synthetic unverified geometry"]
    dump(source / "calculation_records.json", records)

    def hold(rows: list[dict[str, str]]) -> None:
        for row in rows[:6]:
            row["warnings"] = "ENGINEERING_HOLD: synthetic unverified geometry"

    change_rows(source, hold)
    # A declared catchment hold suppresses every diagnostic event, not just the flagged child.
    output = tmp_path / "out"
    assert run_comparison(source, output) == {UNAVAILABLE: 6}
    rows = csv_read(output / "pilbara_rffp_comparison.csv")
    assert all(row["warnings_2000"].startswith("ENGINEERING_HOLD:") for row in rows)
    assert all(row["engineering_status"] == QA for row in rows)
    assert all(row["combined_flow_m3s"] == row["flow_2000_m3s"] == row["flow_2006_m3s"] == "" for row in rows)
    assert all("ENGINEERING_HOLD" in row["reason"] for row in rows)


@pytest.mark.parametrize("field", ["geometry_source", "slope_source"])
@pytest.mark.parametrize("marker", ["Engineering Hold;", "engineering hold", "ENGINEERING_HOLD:"])
def test_declared_snapshot_hold_blocks_stale_calculated_rows(
    source: Path, tmp_path: Path, field: str, marker: str
) -> None:
    inputs = csv_read(source / "catchments.csv")
    inputs[0][field] = f"{marker} synthetic stale calculated data"
    csv_write(source / "catchments.csv", inputs, tuple(inputs[0]))
    records: list[dict[str, object]] = json.loads((source / "calculation_records.json").read_text(encoding="utf-8"))
    for record in records:
        record["input"] = inputs[0]
    dump(source / "calculation_records.json", records)
    seal(source)
    output = tmp_path / "out"
    assert run_comparison(source, output) == {UNAVAILABLE: 6}
    for row in csv_read(output / "pilbara_rffp_comparison.csv"):
        assert row["combined_flow_m3s"] == row["controlling_method"] == ""
        assert row["flow_2000_m3s"] == row["flow_2006_m3s"] == ""
        assert "ENGINEERING_HOLD" in row["reason"]
        assert row["status_2000"] == row["status_2006"] == "CALCULATED_REVIEW"


def test_failed_manifest_write_leaves_no_partial_comparison(
    source: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output = tmp_path / "nested" / "comparison"

    def failed_write(*_args: object, **_kwargs: object) -> None:
        msg = "manifest write failed"
        raise OSError(msg)

    monkeypatch.setattr(json, "dump", failed_write)
    with pytest.raises(OSError, match="manifest write failed"):
        run_comparison(source, output)
    assert not output.exists()
    assert list(output.parent.iterdir()) == []
