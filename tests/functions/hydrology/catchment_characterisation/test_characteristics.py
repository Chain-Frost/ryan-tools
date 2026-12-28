"""Independent profile checks and the review-only PR #5 handoff."""

import csv
import json
import math
from pathlib import Path
from typing import Literal, cast

import pytest

from ryan_library.functions.hydrology.catchment_characterisation import (
    HANDOFF_FIELDS,
    PROFILE_FIELDS,
    RECORD_FIELDS,
    REVIEW_FIELDS,
    export_reviewed,
    index_rows,
    profile_metrics,
    read_table,
    safe_id,
    sha256,
    write_table,
)

FIXTURES = Path(__file__).parents[3] / "fixtures" / "catchment-characterisation"


def test_analytic_profiles() -> None:
    with (FIXTURES / "profile_oracles.csv").open(newline="", encoding="utf-8") as stream:
        for row in csv.DictReader(stream):
            samples = list(
                zip(map(float, row["distances_m"].split(";")), map(float, row["elevations_m"].split(";")), strict=True)
            )
            metrics = profile_metrics(
                samples, orientation=cast("Literal['outlet_first', 'headwater_first']", row["orientation"])
            )
            assert metrics.integral_m2 == pytest.approx(float(row["expected_integral_m2"]), abs=1e-10), row["case"]
            assert metrics.eas_m_per_m == pytest.approx(float(row["expected_eas_m_per_m"]), abs=1e-12), row["case"]


def test_equivalent_profile_unit_spellings() -> None:
    canonical = [(0.0, 100.0), (100.0, 90.0), (300.0, 120.0)]
    expected = profile_metrics(canonical, orientation="outlet_first")
    assert (
        profile_metrics(canonical, orientation="outlet_first", distance_unit="metre", elevation_unit="meter")
        == expected
    )


def test_explicit_profile_units() -> None:
    expected = profile_metrics([(0.0, 100.0), (100.0, 90.0), (300.0, 120.0)], orientation="outlet_first")
    converted = profile_metrics(
        [(0.0, 100_000.0), (0.1, 90_000.0), (0.3, 120_000.0)],
        orientation="outlet_first",
        distance_unit="km",
        elevation_unit="mm",
    )
    assert converted == expected


@pytest.mark.parametrize(("distance_unit", "elevation_unit"), [("m²", "m"), ("m", "mm/h"), ("unknown", "m")])
def test_incompatible_profile_units(distance_unit: str, elevation_unit: str) -> None:
    with pytest.raises(ValueError, match=r"Unknown unit|Incompatible units"):
        profile_metrics(
            [(0, 100), (100, 101)],
            orientation="outlet_first",
            distance_unit=distance_unit,
            elevation_unit=elevation_unit,
        )


def test_depression_is_signed_and_datum_invariant() -> None:
    samples = [(0.0, 100.0), (100.0, 90.0), (300.0, 120.0)]
    answer = profile_metrics(samples, orientation="outlet_first")
    assert answer.minimum_below_outlet_m == -10
    assert answer.uphill_downstream_segments == 1
    assert answer.eas_m_per_km == pytest.approx(100 / 9)
    # Legacy minimum origin adds 10*300 m² and would inflate EAS to 77.777... m/km.
    assert answer == profile_metrics([(x, z + 500) for x, z in samples], orientation="outlet_first")


@pytest.mark.parametrize(
    "samples",
    [
        [],
        [(0.0, 2.0)],
        [(1.0, 2.0), (2.0, 3.0)],
        [(0.0, 2.0), (0.0, 3.0)],
        [(0.0, 2.0), (10.0, 3.0), (5.0, 4.0)],
        [(0.0, 2.0), (10.0, math.nan)],
    ],
)
def test_invalid_profile(samples: list[tuple[float, float]]) -> None:
    with pytest.raises(ValueError):
        profile_metrics(samples, orientation="outlet_first")


@pytest.mark.parametrize("key", ["", "../x", "A.", "CON", "com1.csv", "=bad", "a b", "a" * 81])
def test_bad_id(key: str) -> None:
    with pytest.raises(ValueError):
        safe_id(key)


def test_id_collision() -> None:
    with pytest.raises(ValueError, match="Duplicate"):
        index_rows([{"catchment_id": "Test"}, {"catchment_id": "test"}])


def seal(run: Path, *, synthetic: bool = False, live_synthetic: bool = False) -> None:
    paths = sorted(p for p in run.rglob("*") if p.is_file() and p.name != "manifest.json")
    (run / "manifest.json").write_text(
        json.dumps(
            {
                "schema": "issue7-catchment-run-v1",
                "routing": "synthetic_precomputed" if synthetic else "GRASS r.watershed -s",
                "synthetic_data": synthetic or live_synthetic,
                "files": {p.relative_to(run).as_posix(): sha256(p) for p in paths},
            }
        ),
        encoding="utf-8",
    )


def base_run(run: Path, **changes: str) -> None:
    run.mkdir()
    (run / "terrain").mkdir()
    for file in (
        "catchments.gpkg",
        "directions.tif",
        "accumulation.tif",
        "conditioned.tif",
        "terrain/analysis_dem.tif",
        "terrain/terrain_source_index.tif",
    ):
        # These are deliberately inert stubs: exporter tests do not test GIS geometry.
        (run / file).write_bytes(b"portable stub, not GIS evidence")
    record = {
        "catchment_id": "test",
        "area_m2": "1500000",
        "centroid_lat_deg": "-23.5",
        "centroid_lon_deg": "117.8",
        "outlet_lat_deg": "-23.6",
        "outlet_lon_deg": "117.9",
        "length_m": "3000",
        "eas_m_per_m": "0.002",
        "qa_status": "REVIEW_REQUIRED",
        "warnings": "REVIEW_MAINSTREAM",
        "profile_file": "profile-test.csv",
    }
    record.update(changes)
    write_table(run / "characteristics.csv", RECORD_FIELDS, [record])
    write_table(
        run / "profile-test.csv",
        PROFILE_FIELDS,
        [{"distance_m": str(x), "elevation_m": str(z)} for x, z in [(0, 100), (1000, 102), (3000, 106)]],
    )
    seal(run)


def review_row(run: Path, review: Path, **changes: str) -> None:
    row = {
        "catchment_id": "test",
        "manifest_sha256": sha256(run / "manifest.json"),
        "reviewer": "Synthetic test",
        "review_evidence": "Checked fixture only",
        "region": "other",
        "region_evidence": "Fixture",
    }
    row.update(changes)
    write_table(review, REVIEW_FIELDS, [row])


def test_reviewed_mapping(tmp_path: Path) -> None:
    run, review, output = (tmp_path / n for n in ("run", "review.csv", "output.csv"))
    base_run(run)
    review_row(run, review)
    assert export_reviewed(run, review, output) == 1
    (row,) = read_table(output, HANDOFF_FIELDS)
    assert row["area_km2"] == "1.5"
    assert row["mainstream_length_km"] == "3.0"
    assert row["eas_m_per_km"] == "2.0"
    assert row["coordinate_crs"] == "EPSG:4326"
    assert row["slope_method"] == "equal_area_mainstream"
    assert row["centroid_lat_deg"] == "-23.5"
    assert row["outlet_lon_deg"] == "117.9"
    assert all(not row[k] for k in ("mar_mm", "rain_12h_50ari_mm", "rain_24h_50ari_mm", "rainfall_source"))
    assert sha256(run / "manifest.json") in row["geometry_source"]
    with pytest.raises(FileExistsError):
        export_reviewed(run, review, output)


@pytest.mark.parametrize(
    "changes",
    [
        {"qa_status": "BLOCKED"},
        {"area_m2": "0"},
        {"area_m2": "nan"},
        {"length_m": "2000"},
        {"eas_m_per_m": "-0.002"},
        {"eas_m_per_m": "2"},
        {"outlet_lat_deg": "117"},
        {"profile_file": "missing.csv"},
    ],
)
def test_invalid_characteristics(tmp_path: Path, changes: dict[str, str]) -> None:
    run, review, output = (tmp_path / n for n in ("run", "review.csv", "out.csv"))
    base_run(run, **changes)
    review_row(run, review)
    with pytest.raises(ValueError):
        export_reviewed(run, review, output)
    assert not output.exists()


@pytest.mark.parametrize(
    "changes",
    [
        {"manifest_sha256": "stale"},
        {"reviewer": ""},
        {"review_evidence": ""},
        {"catchment_id": "other"},
        {"region": "pilbara_typical", "region_evidence": ""},
    ],
)
def test_review_gate(tmp_path: Path, changes: dict[str, str]) -> None:
    run, review, output = (tmp_path / n for n in ("run", "review.csv", "out.csv"))
    base_run(run)
    review_row(run, review, **changes)
    with pytest.raises(ValueError):
        export_reviewed(run, review, output)
    assert not output.exists()


def test_hash_tamper(tmp_path: Path) -> None:
    run, review, output = (tmp_path / n for n in ("run", "review.csv", "out.csv"))
    base_run(run)
    review_row(run, review)
    (run / "profile-test.csv").write_text("rewritten", encoding="utf-8")
    with pytest.raises(ValueError, match="changed run artefact"):
        export_reviewed(run, review, output)


@pytest.mark.parametrize("live_synthetic", [False, True])
def test_synthetic_requires_opt_in(tmp_path: Path, live_synthetic: bool) -> None:
    run, review, output = (tmp_path / n for n in ("run", "review.csv", "out.csv"))
    base_run(run)
    seal(run, synthetic=not live_synthetic, live_synthetic=live_synthetic)
    review_row(run, review)
    with pytest.raises(ValueError, match="Synthetic"):
        export_reviewed(run, review, output)
    export_reviewed(run, review, output, allow_synthetic=True)
    assert read_table(output, HANDOFF_FIELDS)[0]["geometry_source"].startswith("SYNTHETIC OFFLINE TEST")


def test_live_synthetic_cannot_claim_applicability(tmp_path: Path) -> None:
    run, review, output = (tmp_path / n for n in ("run", "review.csv", "out.csv"))
    base_run(run)
    seal(run, live_synthetic=True)
    review_row(run, review, region="pilbara_typical", region_evidence="Invented")
    with pytest.raises(ValueError, match="Synthetic test cannot establish regional applicability"):
        export_reviewed(run, review, output, allow_synthetic=True)
