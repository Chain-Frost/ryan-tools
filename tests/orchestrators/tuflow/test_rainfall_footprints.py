"""Exercise whole-catchment coverage and exact geometry identity."""

from __future__ import annotations

import hashlib
from pathlib import Path

import fiona
import pytest
from pyproj import CRS
from shapely.geometry import MultiPolygon, Polygon, box, mapping

from ryan_library.orchestrators.tuflow.rainfall_footprints import measure_footprint, read_footprints

# The WA generation records hash native geographic geometry before publication.
_CRS = "EPSG:4283"
_FOOTPRINT = box(116.99, -31.01, 117.01, -30.99)


def _strip(west: float, east: float) -> Polygon:
    return box(west, -31.02, east, -30.98)


def _catchments(path: Path, features: list[tuple[str, Polygon | MultiPolygon]]) -> None:
    with fiona.open(
        path,
        "w",
        driver="GPKG",
        layer="catchments",
        crs_wkt=CRS(_CRS).to_wkt(),
        schema={"geometry": "MultiPolygon", "properties": {"catchment": "str"}},
    ) as output:
        for name, polygon in features:
            stored = MultiPolygon([polygon]) if isinstance(polygon, Polygon) else polygon
            output.write({"geometry": mapping(stored), "properties": {"catchment": name}})


@pytest.mark.parametrize(
    ("case", "regions", "status", "shares", "touches", "overlap", "uncovered"),
    [
        (
            "crossing",
            {"West": (116.98, 117), "East": (117, 117.02), "Touch": (117.01, 117.03)},
            "crossing",
            {"West": 50, "East": 50},
            ("Touch",),
            0,
            0,
        ),
        (
            "touching",
            {"Touch": (117.01, 117.03)},
            "touching",
            {},
            ("Touch",),
            0,
            100,
        ),
        (
            "inside",
            {"Cover": (116.98, 117.01), "Touch": (117.01, 117.03)},
            "inside",
            {"Cover": 100},
            ("Touch",),
            0,
            0,
        ),
        (
            "gap",
            {"West": (116.98, 116.9975), "East": (117.0025, 117.02)},
            "crossing",
            {"West": 37.5, "East": 37.5},
            (),
            0,
            25,
        ),
        (
            "overlap",
            {"West": (116.98, 117.0025), "East": (116.9975, 117.02), "Third": (116.999, 117.001)},
            "crossing",
            {"West": 62.5, "East": 62.5, "Third": 10},
            (),
            25,
            0,
        ),
        (
            "full overlap",
            {"First": (116.98, 117.02), "Second": (116.97, 117.03)},
            "overlap",
            {"First": 100, "Second": 100},
            (),
            100,
            0,
        ),
        ("partial", {"West": (116.98, 117)}, "partial", {"West": 50}, (), 0, 50),
        ("outside", {"Remote": (117.02, 117.03)}, "outside", {}, (), 0, 100),
    ],
)
def test_catchment_measures_area_and_zero_area_contacts(
    case: str,
    regions: dict[str, tuple[float, float]],
    status: str,
    shares: dict[str, float],
    touches: tuple[str, ...],
    overlap: float,
    uncovered: float,
) -> None:
    report = measure_footprint(
        case, _FOOTPRINT, _CRS, CRS(_CRS).to_wkt(), {name: _strip(*limits) for name, limits in regions.items()}
    )

    assert report.name == case
    assert report.status == status
    assert report.touches == touches
    assert {share.name: share.percent for share in report.shares} == pytest.approx(shares, abs=0.01)
    assert report.overlap_percent == pytest.approx(overlap, abs=0.01)
    assert report.uncovered_percent == pytest.approx(uncovered, abs=0.01)
    if case == "crossing":
        assert sum(share.area_km2 for share in report.shares) == pytest.approx(4.23, abs=0.04)


def test_geopackage_multipolygon_matches_original_polygon_digest(tmp_path: Path) -> None:
    path = tmp_path / "catchments.gpkg"
    multipart = MultiPolygon([_FOOTPRINT, box(117.02, -31.01, 117.03, -30.99)])
    _catchments(path, [("single", _FOOTPRINT), ("multipart", multipart)])

    footprints = read_footprints(path)

    for name, producer_geometry in (("single", _FOOTPRINT), ("multipart", multipart)):
        key = (_CRS, hashlib.sha256(producer_geometry.wkb).hexdigest())
        returned_name, returned_geometry = footprints[key]
        assert returned_name == name
        assert returned_geometry.equals(producer_geometry)


def test_duplicate_geometry_is_rejected(tmp_path: Path) -> None:
    path = tmp_path / "catchments.gpkg"
    _catchments(path, [("first", _FOOTPRINT), ("second", MultiPolygon([_FOOTPRINT]))])

    with pytest.raises(ValueError, match=r"(?i)duplicate|ambiguous"):
        read_footprints(path)
