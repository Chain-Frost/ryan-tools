"""Exercise region review with explicit synthetic polygon layers and rainfall points."""

import hashlib
from pathlib import Path

import fiona
import pytest
from pyproj import CRS, Transformer
from shapely.geometry import Polygon, box, mapping

from ryan_library.orchestrators.tuflow.rainfall_regions import RegionLayer, review_regions


def _layer(path: Path, polygons: list[tuple[str, Polygon]], crs: str = "EPSG:4326") -> RegionLayer:
    with fiona.open(
        path,
        "w",
        driver="GPKG",
        layer="regions",
        crs_wkt=CRS(crs).to_wkt(),
        schema={"geometry": "Polygon", "properties": {"name": "str"}},
    ) as output:
        for name, polygon in polygons:
            output.write({"geometry": mapping(polygon), "properties": {"name": name}})
    return RegionLayer("arf", path, "regions", "name")


def _curve(longitude: float, latitude: float) -> dict[str, object]:
    return {"location": {"longitude": longitude, "latitude": latitude, "crs": "EPSG:4326", "role": "centroid"}}


def test_dissolved_regions_and_shared_boundary(tmp_path: Path) -> None:
    layer = _layer(
        tmp_path / "regions.gpkg",
        [
            ("West", box(116.99, -31.01, 116.995, -30.99)),
            ("West", box(116.995, -31.01, 117.00, -30.99)),
            ("East", box(117.00, -31.01, 117.01, -30.99)),
        ],
    )
    reviews = {
        row.curve_id: row
        for row in review_regions(
            {"seam": _curve(116.995, -31), "edge": _curve(117, -31), "outside": _curve(117.02, -31)},
            (layer,),
        )
    }

    inside = reviews["seam"]
    assert inside.purpose == "arf"
    assert inside.status == "inside"
    assert len(inside.regions) == 2
    assert {region.name: region.covers for region in inside.regions} == {"West": True, "East": False}
    assert [region.distance_km for region in inside.regions] == pytest.approx([0.478, 0.478], abs=0.01)

    boundary = reviews["edge"]
    assert boundary.status == "boundary"
    assert [(region.name, region.covers) for region in boundary.regions] == [("East", True), ("West", True)]
    assert [region.distance_km for region in boundary.regions] == pytest.approx([0, 0], abs=1e-6)

    outside = reviews["outside"]
    assert outside.status == "outside"
    assert [(region.name, region.covers) for region in outside.regions] == [("East", False), ("West", False)]
    assert [region.distance_km for region in outside.regions] == pytest.approx([0.955, 1.910], abs=0.01)


def test_overlapping_regions_are_reported_without_assigning_one(tmp_path: Path) -> None:
    layer = _layer(
        tmp_path / "regions.gpkg",
        [("Wider", box(116.98, -31.02, 117.02, -30.98)), ("Narrower", box(116.99, -31.01, 117.01, -30.99))],
    )

    curve = {**_curve(117, -31), "region_labels": [["arf", "Reported"]]}
    (review,) = review_regions({"curve": curve}, (layer,))

    assert review.status == "overlap"
    assert [(region.name, region.covers) for region in review.regions] == [("Narrower", True), ("Wider", True)]
    assert [region.distance_km for region in review.regions] == pytest.approx([0.955, 1.910], abs=0.01)
    assert review.provider_region == "Reported"
    assert "mismatch" in review.detail
    assert review.source == layer
    assert review.sha256 == hashlib.sha256(layer.path.read_bytes()).hexdigest()


@pytest.mark.parametrize("crs", ["EPSG:4326", "EPSG:32750"])
def test_geographic_and_projected_layers_return_distances_in_kilometres(tmp_path: Path, crs: str) -> None:
    transform = Transformer.from_crs("EPSG:4326", crs, always_xy=True)
    corners = [(116.99, -31.01), (117.01, -31.01), (117.01, -30.99), (116.99, -30.99)]
    region = Polygon([transform.transform(x, y) for x, y in corners])
    layer = _layer(tmp_path / "regions.gpkg", [("Region", region)], crs)

    (review,) = review_regions({"curve": _curve(117.02, -31)}, (layer,))

    assert review.status == "outside"
    assert review.regions[0].distance_km == pytest.approx(0.955, abs=0.01)


def test_unavailable_location_layer_and_field_are_explicit(tmp_path: Path) -> None:
    layer = _layer(tmp_path / "regions.gpkg", [("Region", box(116.99, -31.01, 117.01, -30.99))])
    absent_layer = RegionLayer("rainfall", tmp_path / "absent.gpkg", "regions", "name")
    absent_field = RegionLayer("loss", layer.path, "regions", "absent")
    reviews = {
        (row.curve_id, row.purpose): row
        for row in review_regions({"valid": _curve(117, -31), "missing": {}}, (layer, absent_layer, absent_field))
    }

    assert reviews["valid", "arf"].status == "inside"
    for key in (("missing", "arf"), ("valid", "rainfall"), ("valid", "loss")):
        review = reviews[key]
        assert review.status == "unavailable"
        assert not review.regions
        assert review.detail
