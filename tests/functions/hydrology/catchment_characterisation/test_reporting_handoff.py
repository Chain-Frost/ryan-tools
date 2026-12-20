"""Synthetic file-contract tests, not native geometry or design acceptance."""

import json
from pathlib import Path

import pytest

from ryan_library.functions.hydrology.catchment_characterisation import (
    HANDOFF_FIELDS,
    PROFILE_FIELDS,
    RECORD_FIELDS,
    REVIEW_FIELDS,
    export_reviewed,
    read_table,
    sha256,
    write_table,
)


def make_run(run: Path) -> None:
    run.mkdir()
    (run / "terrain").mkdir()
    for name in (
        "catchments.gpkg",
        "directions.tif",
        "accumulation.tif",
        "conditioned.tif",
        "terrain/analysis_dem.tif",
        "terrain/terrain_source_index.tif",
    ):
        (run / name).write_bytes(b"inert fixture; not GIS evidence")
    rows: list[dict[str, str]] = []
    for key, status, warnings in (
        ("held", "REVIEW_REQUIRED", "REFERENCE_AREA_OR_OVERLAP_REVIEW"),
        ("accepted", "REVIEW_REQUIRED", "OUTLET_SNAPPED_REVIEW;NESTED_FULL_AREA_DO_NOT_SUM"),
        ("blocked", "BLOCKED", "EXTRACTION_FAILED: missing terrain"),
    ):
        rows.append(
            {
                "catchment_id": key,
                "area_m2": "1000000",
                "centroid_lat_deg": "-23.5",
                "centroid_lon_deg": "117.8",
                "outlet_lat_deg": "-23.6",
                "outlet_lon_deg": "117.9",
                "length_m": "1000",
                "eas_m_per_m": "0.002",
                "qa_status": status,
                "warnings": warnings,
                "profile_file": f"profile-{key}.csv",
            }
        )
        write_table(
            run / f"profile-{key}.csv",
            PROFILE_FIELDS,
            [{"distance_m": "0", "elevation_m": "100"}, {"distance_m": "1000", "elevation_m": "102"}],
        )
    write_table(run / "characteristics.csv", RECORD_FIELDS, rows)
    seal(run)


def seal(run: Path) -> None:
    (run / "manifest.json").write_text(
        json.dumps(
            {
                "schema": "issue7-catchment-run-v1",
                "routing": "synthetic_precomputed",
                "files": {
                    p.relative_to(run).as_posix(): sha256(p)
                    for p in sorted(run.rglob("*"))
                    if p.is_file() and p.name != "manifest.json"
                },
            }
        ),
        encoding="utf-8",
    )


def approval(run: Path, review: Path, key: str = "accepted") -> None:
    write_table(
        review,
        REVIEW_FIELDS,
        [
            {
                "catchment_id": key,
                "manifest_sha256": sha256(run / "manifest.json"),
                "reviewer": "Synthetic reviewer",
                "review_evidence": "Fixture only; snap and nesting reviewed",
                "region": "other",
                "region_evidence": "Synthetic fixture",
            }
        ],
    )


def test_retains_held_ids_without_candidate_values(tmp_path: Path) -> None:
    run, review, output = (tmp_path / n for n in ("run", "review.csv", "report.csv"))
    make_run(run)
    approval(run, review)
    assert export_reviewed(run, review, output, allow_synthetic=True, include_held=True) == 3
    held, accepted, blocked = read_table(output, HANDOFF_FIELDS)
    assert [row["catchment_id"] for row in (held, accepted, blocked)] == ["held", "accepted", "blocked"]
    for row, warning in ((held, "REFERENCE_AREA_OR_OVERLAP_REVIEW"), (blocked, "EXTRACTION_FAILED: missing terrain")):
        assert all(
            not row[field]
            for field in HANDOFF_FIELDS
            if field not in {"catchment_id", "geometry_source", "slope_source"}
        )
        for field in ("geometry_source", "slope_source"):
            assert "ENGINEERING HOLD" in row[field]
            assert warning in row[field]
            assert sha256(run / "manifest.json") in row[field]
    assert accepted["area_km2"] == "1.0"
    assert accepted["mainstream_length_km"] == "1.0"
    assert accepted["eas_m_per_km"] == "2.0"
    for field in ("geometry_source", "slope_source"):
        assert "OUTLET_SNAPPED_REVIEW;NESTED_FULL_AREA_DO_NOT_SUM" in accepted[field]
        assert "REVIEW_REQUIRED" in accepted[field]
        assert "Fixture only; snap and nesting reviewed" in accepted[field]
    strict = tmp_path / "strict.csv"
    assert export_reviewed(run, review, strict, allow_synthetic=True) == 1
    assert read_table(strict, HANDOFF_FIELDS) == [accepted]


def test_all_held_requires_explicit_mode_and_synthetic_opt_in(tmp_path: Path) -> None:
    run, review, output = (tmp_path / n for n in ("run", "review.csv", "report.csv"))
    make_run(run)
    write_table(review, REVIEW_FIELDS, [])
    with pytest.raises(ValueError):
        export_reviewed(run, review, output, allow_synthetic=True)
    with pytest.raises(ValueError, match="Synthetic"):
        export_reviewed(run, review, output, include_held=True)
    assert not output.exists()
    assert export_reviewed(run, review, output, include_held=True, allow_synthetic=True) == 3
    assert all(not row["area_km2"] and not row["region"] for row in read_table(output, HANDOFF_FIELDS))


@pytest.mark.parametrize("key", ["blocked", "unknown"])
def test_cannot_convert_invalid_approval_to_hold(tmp_path: Path, key: str) -> None:
    run, review, output = (tmp_path / n for n in ("run", "review.csv", "report.csv"))
    make_run(run)
    approval(run, review, key)
    with pytest.raises(ValueError):
        export_reviewed(run, review, output, allow_synthetic=True, include_held=True)
    assert not output.exists()


def test_profile_must_belong_to_reviewed_id(tmp_path: Path) -> None:
    run, review, output = (tmp_path / n for n in ("run", "review.csv", "report.csv"))
    make_run(run)
    path = run / "characteristics.csv"
    rows = read_table(path, RECORD_FIELDS)
    rows[1]["profile_file"] = "profile-held.csv"
    path.unlink()
    write_table(path, RECORD_FIELDS, rows)
    seal(run)
    approval(run, review)
    with pytest.raises(ValueError, match="mismatched sealed profile"):
        export_reviewed(run, review, output, allow_synthetic=True, include_held=True)
    assert not output.exists()


def test_tampered_run_rejected_in_all_held_mode(tmp_path: Path) -> None:
    run, review, output = (tmp_path / n for n in ("run", "review.csv", "report.csv"))
    make_run(run)
    write_table(review, REVIEW_FIELDS, [])
    (run / "characteristics.csv").write_text("changed", encoding="utf-8")
    with pytest.raises(ValueError, match="changed run artefact"):
        export_reviewed(run, review, output, allow_synthetic=True, include_held=True)
    assert not output.exists()


@pytest.mark.parametrize("option", ["reference", "snap"])
def test_declared_optional_qa_must_be_sealed(tmp_path: Path, option: str) -> None:
    run, review, output = (tmp_path / n for n in ("run", "review.csv", "report.csv"))
    make_run(run)
    path = run / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest["optional_qa"] = {option: {}}
    path.write_text(json.dumps(manifest), encoding="utf-8")
    write_table(review, REVIEW_FIELDS, [])
    with pytest.raises(ValueError, match="Missing sealed optional QA"):
        export_reviewed(run, review, output, allow_synthetic=True, include_held=True)
    assert not output.exists()


def test_both_declared_optional_qa_outputs_allow_held_reporting(tmp_path: Path) -> None:
    run, review, output = (tmp_path / n for n in ("run", "review.csv", "report.csv"))
    make_run(run)
    for name in ("reference_comparison.csv", "snap_sensitivity.csv", "qa_diagnostics.json"):
        (run / name).write_text("inert sealed QA fixture; not GIS evidence", encoding="utf-8")
    seal(run)
    path = run / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest["optional_qa"] = {"reference": {}, "snap": {}}
    path.write_text(json.dumps(manifest), encoding="utf-8")
    write_table(review, REVIEW_FIELDS, [])
    assert export_reviewed(run, review, output, allow_synthetic=True, include_held=True) == 3
    rows = read_table(output, HANDOFF_FIELDS)
    assert [row["catchment_id"] for row in rows] == ["held", "accepted", "blocked"]
    assert all(not row["area_km2"] and "ENGINEERING HOLD" in row["geometry_source"] for row in rows)
    # Changing a declared QA file must fail even when no catchment is approved.
    (run / "snap_sensitivity.csv").write_text("changed", encoding="utf-8")
    with pytest.raises(ValueError, match="changed run artefact"):
        export_reviewed(run, review, tmp_path / "tampered.csv", allow_synthetic=True, include_held=True)
