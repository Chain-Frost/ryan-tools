"""Read-only candidate GIS evidence, without synthetic engineering approvals."""

import json
from contextlib import AbstractContextManager
from importlib import import_module
from pathlib import Path
from typing import Protocol, cast

import openpyxl
import pytest
from pyproj import Transformer
from shapely.geometry import Polygon, box, mapping
from shapely.ops import transform

from ryan_library.orchestrators.hydrology.regional_boundary_review import (
    SCHEMA,
    load_features,
    review_boundaries,
)
from ryan_library.orchestrators.hydrology.regional_hydrology_workflow import (
    ReviewedInput,
    digest,
    object_value,
    run_project,
)

from .test_consolidated import workbook_records
from .test_workflow import FIXTURES, make_config


def _pin(path: Path) -> dict[str, str]:
    return {"path": str(path), "sha256": digest(path), "review_evidence": "Synthetic candidate fixture only"}


def _file(path: Path) -> ReviewedInput:
    return ReviewedInput(path, digest(path), "Synthetic test only")


class _FixtureWriter(Protocol):
    def write(self, record: dict[str, object]) -> None: ...


def _write(path: Path, layer: str, geometries: list[tuple[str, Polygon]], crs: str = "EPSG:9473") -> None:
    fiona = import_module("fiona")
    writer = cast(
        AbstractContextManager[_FixtureWriter],
        fiona.open(
            path,
            mode="w",
            driver="GPKG",
            layer=layer,
            crs=crs,
            schema={"geometry": "Polygon", "properties": {"catchment_id": "str", "custom": "str"}},
        ),
    )
    with writer as dataset:
        for cid, polygon in geometries:
            dataset.write({"geometry": mapping(polygon), "properties": {"catchment_id": cid, "custom": "keep me"}})


def _sites(audit: dict[str, object]) -> dict[str, list[dict[str, object]]]:
    return cast(dict[str, list[dict[str, object]]], object_value(audit["sites"]))


def _fixture(tmp_path: Path) -> tuple[Path, Path]:
    t = Transformer.from_crs("EPSG:4326", "EPSG:9473", always_xy=True)
    x, y = t.transform(121, -22)
    zone = box(x, y, x + 1000, y + 1000)
    boundaries = tmp_path / "regions.gpkg"
    _write(boundaries, "regions", [("zone", zone)])
    catalogue = tmp_path / "catalogue.json"
    catalogue.write_text(
        json.dumps(
            {
                "schema": SCHEMA,
                "catchment_layer": "catchments",
                "catchment_id_field": "catchment_id",
                "nearby_km": 0.5,
                "datasets": [
                    {
                        "family": "ARR1987",
                        "input": _pin(boundaries),
                        "layer": "regions",
                        "features": {
                            "1": {"key": "arr_zone_1", "method_region": "south_west", "note": "Candidate only"}
                        },
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    polygons = tmp_path / "catchments.gpkg"
    _write(
        polygons,
        "catchments",
        [
            ("inside", box(x + 100, y + 100, x + 200, y + 200)),
            ("cross", box(x + 900, y + 100, x + 1100, y + 200)),
            ("touch", box(x + 1000, y + 100, x + 1100, y + 200)),
            ("near", box(x + 1200, y + 100, x + 1300, y + 200)),
            ("outside", box(x + 2000, y + 100, x + 2100, y + 200)),
            ("held", box(x + 100, y + 100, x + 200, y + 200)),
        ],
    )
    return catalogue, polygons


def test_candidate_overlap_and_holds(tmp_path: Path) -> None:
    catalogue, polygons = _fixture(tmp_path)
    audit = review_boundaries(
        _file(catalogue), _file(polygons), {"inside", "cross", "touch", "near", "outside", "held"}, {"held"}
    )
    sites = _sites(audit)
    for cid, state, overlap in [
        ("inside", "covers", 100),
        ("cross", "crosses", 50),
        ("touch", "touches", 0),
        ("near", "disjoint", 0),
        ("outside", "disjoint", 0),
    ]:
        row = sites[cid][0]
        assert row["relation"] == state
        assert row["overlap_percent"] == pytest.approx(overlap)
        assert row["status"] == "reviewed_candidate_not_approved"
        assert object_value(row["attributes"])["custom"] == "keep me"
    assert sites["held"] == []
    assert sites["inside"][0]["comparison_role"] == "covered_near_edge"
    assert sites["cross"][0]["comparison_role"] == "boundary_crossing"
    assert sites["touch"][0]["comparison_role"] == "boundary_touch"
    assert sites["near"][0]["comparison_role"] == "nearby_comparison"
    assert sites["near"][0]["distance_to_region_km"] == pytest.approx(0.2)
    assert sites["outside"][0]["comparison_role"] == "outside_search_radius"


def test_source_tampering_and_incomplete_inventory(tmp_path: Path) -> None:
    catalogue, _ = _fixture(tmp_path)
    raw = json.loads(catalogue.read_text())
    raw["datasets"][0]["features"] = {}
    catalogue.write_text(json.dumps(raw))
    with pytest.raises(ValueError, match="feature"):
        load_features(_file(catalogue))
    raw["datasets"][0]["features"] = {"1": {"key": "custom", "method_region": "south_west", "note": "Candidate only"}}
    catalogue.write_text(json.dumps(raw))
    source = tmp_path / "regions.gpkg"
    with source.open("ab") as stream:
        stream.write(b"tamper")
    with pytest.raises(ValueError, match="changed reviewed input"):
        load_features(_file(catalogue))


def test_rffe_cannot_map_to_local_method(tmp_path: Path) -> None:
    catalogue, _ = _fixture(tmp_path)
    raw = json.loads(catalogue.read_text())
    raw["datasets"][0]["family"] = "RFFE"
    catalogue.write_text(json.dumps(raw))
    with pytest.raises(ValueError, match="RFFE used as a local method"):
        load_features(_file(catalogue))


@pytest.mark.parametrize("crs", ["EPSG:7851", "EPSG:4326"])
def test_zone51_and_geographic_reproject(tmp_path: Path, crs: str) -> None:
    catalogue, polygons = _fixture(tmp_path)
    _, features = load_features(_file(catalogue))
    point = features[0].geometry.centroid
    t = Transformer.from_crs("EPSG:9473", crs, always_xy=True)
    geom = transform(t.transform, box(point.x - 50, point.y - 50, point.x + 50, point.y + 50))
    polygons.unlink()
    assert isinstance(geom, Polygon)
    _write(polygons, "catchments", [("inside", geom)], crs)
    audit = review_boundaries(_file(catalogue), _file(polygons), {"inside"}, set())
    assert _sites(audit)["inside"][0]["overlap_percent"] == pytest.approx(100)
    assert audit["catchment_crs"] == crs


def test_candidate_report_integration(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise candidate reporting with an explicitly mocked sealed geometry replay.

    Original geometry replay is tested elsewhere; these are synthetic polygons
    and no authentic terrain or catchment-characterisation run is inferred.
    """
    import csv

    from ryan_library.orchestrators.hydrology import regional_hydrology_workflow as workflow

    source = tmp_path / "input.csv"
    source.write_bytes((FIXTURES / "catchments.csv").read_bytes())
    config = make_config(tmp_path, source)
    catalogue, polygons = _fixture(tmp_path)
    _, features = load_features(_file(catalogue))
    p = features[0].geometry.centroid
    with source.open() as stream:
        ids = [row["catchment_id"] for row in csv.DictReader(stream)]
    polygons.unlink()
    _write(polygons, "catchments", [(cid, box(p.x - 10, p.y - 10, p.x + 10, p.y + 10)) for cid in ids])
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"files": {"catchments.gpkg": digest(polygons)}}))
    review = tmp_path / "review.csv"
    review.write_text("Explicit synthetic fixture; geometry replay mocked")
    # geometry verifies a distinct sealed directory; put test inputs there.
    run = tmp_path / "geometry"
    run.mkdir()
    for file in (manifest, review, polygons):
        file.rename(run / file.name)
    raw = json.loads(config.read_text())
    raw.update(
        geometry_manifest=_pin(run / manifest.name),
        geometry_review=_pin(run / review.name),
        regional_boundary_catalogue=_pin(catalogue),
    )
    config.write_text(json.dumps(raw))

    def mocked_geometry_replay(*_paths: Path) -> None:
        pass

    monkeypatch.setattr(workflow, "check_geometry", mocked_geometry_replay)
    output = run_project(config)
    assert (output / "regional_boundary_audit.json").is_file()
    with (output / "excel" / "regional_hydrology_consolidated.xlsx").open("rb") as stream:
        book = openpyxl.load_workbook(stream, read_only=True)
        rows = workbook_records(book, "Method Applicability")
        book.close()
    selected = [r for r in rows if r["Scope"] == "Method selection"]
    diagnostic = [r for r in rows if r["Scope"] == "Geographic candidate review"]
    assert len(selected) == 32 * len(ids)
    assert len(diagnostic) == len(ids)
    assert {r["Check"] for r in diagnostic} == {"Not approved", "Geometry held"}
    assert any("not approved" in str(r["Reason"]) for r in selected)
    assert digest(catalogue) == raw["regional_boundary_catalogue"]["sha256"]


def test_two_adjacent_regions(tmp_path: Path) -> None:
    catalogue, polygons = _fixture(tmp_path)
    raw = json.loads(catalogue.read_text())
    dataset = raw["datasets"][0]
    path = tmp_path / "regions.gpkg"
    _, features = load_features(_file(catalogue))
    x, y, x1, y1 = features[0].geometry.bounds
    path.unlink()
    _write(path, "regions", [("west", box(x, y, x1, y1)), ("east", box(x1, y, x1 + 1000, y1))])
    dataset["input"] = _pin(path)
    dataset["features"]["2"] = {"key": "arr_zone_2", "method_region": "wheatbelt", "note": "Candidate only"}
    catalogue.write_text(json.dumps(raw))
    polygons.unlink()
    _write(
        polygons,
        "catchments",
        [
            ("cross", box(x1 - 100, y + 100, x1 + 100, y + 200)),
            ("near", box(x1 - 100, y + 100, x1 - 50, y + 200)),
        ],
    )
    audit = review_boundaries(_file(catalogue), _file(polygons), {"cross", "near"}, set())
    assert [r["comparison_role"] for r in _sites(audit)["cross"]] == ["boundary_crossing"] * 2
    assert [r["overlap_percent"] for r in _sites(audit)["cross"]] == pytest.approx([50, 50])
    assert [r["comparison_role"] for r in _sites(audit)["near"]] == ["covered_near_edge", "nearby_comparison"]
    assert _sites(audit)["near"][1]["distance_to_region_km"] == pytest.approx(0.05)
    raw["nearby_km"] = 0
    catalogue.write_text(json.dumps(raw))
    audit = review_boundaries(_file(catalogue), _file(polygons), {"cross", "near"}, set())
    assert _sites(audit)["near"][1]["comparison_role"] == "outside_search_radius"
    assert [r["comparison_role"] for r in _sites(audit)["cross"]] == ["boundary_crossing"] * 2


@pytest.mark.parametrize("invalid", [-1, True, "10", float("inf")])
def test_invalid_trial_radius(tmp_path: Path, invalid: object) -> None:
    catalogue, _ = _fixture(tmp_path)
    raw = json.loads(catalogue.read_text())
    raw["nearby_km"] = invalid
    catalogue.write_text(json.dumps(raw))
    with pytest.raises(ValueError, match=r"search radius|Non-finite JSON token"):
        load_features(_file(catalogue))
