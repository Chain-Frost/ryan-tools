"""Independent controls for profile stations, road sags and terrain differences."""

import csv
import json
from pathlib import Path

import geopandas as gpd
import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin
from ryan_library.functions.delivery_spatial import raster_change_table
from ryan_library.functions.gdal.profiling import sample_raster_along_line
from ryan_library.functions.hydrology.road_profile import RoadSag, road_sags
from shapely.geometry import LineString

from ryan_library.orchestrators.tuflow.longitudinal_review import ProfileCase, publish_longitudinal_review


def _grid(path: Path, data: list[float], *, datum: str = "", unit: str = "", east: float = 500) -> Path:
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=len(data),
        height=1,
        count=1,
        dtype="float64",
        crs="EPSG:7850",
        transform=from_origin(east, 700, 2, 3),
        nodata=-9999,
    ) as grid:
        grid.write(np.array([data], dtype=np.float64), 1)
        if unit:
            grid.set_band_unit(1, unit)
        if datum:
            grid.update_tags(vertical_datum=datum)
    return path


def test_sags_require_two_valid_flanks_and_keep_level_bottoms() -> None:
    values = np.array([8, 6, 6, 9, np.nan, 2, 3, 1, 4, 0], dtype=np.float64)
    assert road_sags(values) == (RoadSag(1, 2, 6, 2, 3), RoadSag(7, 7, 1, 2, 3))
    assert road_sags(np.array([2, 2, 2], dtype=np.float64)) == ()


def test_longitudinal_review_reports_station_and_energy_controls(tmp_path: Path) -> None:
    line_path = tmp_path / "road.gpkg"
    gpd.GeoDataFrame(
        {"Code": ["Road A"]}, geometry=[LineString([(501, 698.5), (517, 698.5)])], crs="EPSG:7850"
    ).to_file(line_path, layer="road")  # pyright: ignore[reportUnknownMemberType]
    ground = _grid(tmp_path / "ground.tif", [12, 10, 10, 11, -9999, 6, 9, 4, 8])
    water = _grid(tmp_path / "water.tif", [14, 12, 12, 10, 10, 8, 11, -9999, 8], datum="AHD", unit="metre")
    speed = _grid(tmp_path / "speed.tif", [2] * 9, unit="metre/second")
    cases = (ProfileCase("Instantaneous", water, speed),)
    dest = tmp_path / "review"

    assert publish_longitudinal_review(line_path, ground, None, vertical_datum="AHD") == [
        {"profile_id": "Road A", "length_m": 16}
    ]
    assert not dest.exists()
    result = publish_longitudinal_review(
        line_path, ground, dest, cases=cases, vertical_datum="AHD", method="nearest", spacing_m=2, include_sags=True
    )
    assert result[0]["valid_terrain_stations"] == 8
    assert result[0]["road_low_point_count"] == 2
    assert (dest / "profile_001.png").read_bytes().startswith(b"\x89PNG\r\n\x1a\n")
    manifest = json.loads((dest / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["cases"][0]["water_level"] == str(water)
    assert manifest["horizontal_crs"] == "EPSG:7850"
    with (dest / "stations.csv").open(newline="", encoding="utf-8") as table:
        stations = list(csv.DictReader(table))
    assert len(stations) == 9
    assert float(stations[-1]["chainage_m"]) == 16
    assert float(stations[0]["energy_grade_m"]) == pytest.approx(14 + 4 / 19.6133)
    assert float(stations[3]["water_minus_terrain_m"]) == -1
    assert stations[3]["energy_grade_m"] == ""
    assert stations[4]["terrain_m"] == stations[4]["water_minus_terrain_m"] == ""
    assert stations[7]["water_level_m"] == stations[7]["energy_grade_m"] == ""
    assert float(stations[8]["water_minus_terrain_m"]) == 0
    with (dest / "road_low_points.csv").open(newline="", encoding="utf-8") as table:
        lows = list(csv.DictReader(table))
    assert [float(low["mid_chainage_m"]) for low in lows] == [3, 14]
    assert [float(low["easting_m"]) for low in lows] == [504, 515]
    with pytest.raises(FileExistsError):
        publish_longitudinal_review(line_path, ground, dest, vertical_datum="AHD")
    with pytest.raises(ValueError, match="differs from declared"):
        publish_longitudinal_review(line_path, ground, tmp_path / "datum", cases=cases, vertical_datum="local")
    assert not (tmp_path / "datum").exists()
    incompatible_speed = _grid(tmp_path / "speed_kmh.tif", [7.2] * 9, unit="km/h")
    with pytest.raises(ValueError, match=r"unit .*received 'km/h'"):
        publish_longitudinal_review(
            line_path,
            ground,
            tmp_path / "bad_unit",
            vertical_datum="AHD",
            cases=(ProfileCase("Incompatible", water, incompatible_speed),),
        )
    assert not (tmp_path / "bad_unit").exists()


def test_sampler_preserves_valid_values_next_to_the_nodata_value(tmp_path: Path) -> None:
    ground = _grid(tmp_path / "ground.tif", [-9999, -9999.01, 10])
    _, samples = sample_raster_along_line(LineString([(499, 698.5), (505, 698.5)]), ground, 2, method="nearest")
    np.testing.assert_allclose(samples, [np.nan, np.nan, -9999.01, 10], atol=0, rtol=0)
    _, outside = sample_raster_along_line(LineString([(1, 2), (2, 2)]), ground, 1)
    assert np.isnan(outside).all()


def test_difference_uses_only_paired_cells_and_retains_absolute_volumes(tmp_path: Path) -> None:
    base = _grid(tmp_path / "base.tif", [10, 4, 0, -9999, 3, -9999])
    revised = _grid(tmp_path / "revised.tif", [8, 5, 0, 1, -9999, -9999], datum="AHD")
    difference = tmp_path / "difference.tif"
    table = raster_change_table(terrain=(base, revised), terrain_vertical_datum="AHD", terrain_difference=difference)
    rows = table.set_index("terrain_change")
    assert rows["cell_count"].to_dict() == dict.fromkeys(
        ("cut", "fill", "unchanged", "base_only", "revised_only", "neither"), 1
    )
    assert rows["signed_volume_m3"].to_dict() == {
        "cut": -12,
        "fill": 6,
        "unchanged": 0,
        "base_only": None,
        "revised_only": None,
        "neither": None,
    }
    with rasterio.open(difference) as grid:
        np.testing.assert_allclose(grid.read(1), [[-2, 1, 0, np.nan, np.nan, np.nan]], atol=0, rtol=0)
        assert grid.transform == from_origin(500, 700, 2, 3)
        assert grid.units == ("m",)
        assert grid.tags()["vertical_datum"] == "AHD"
        assert grid.crs.to_epsg() == 7850
    before = difference.read_bytes()
    with pytest.raises(FileExistsError):
        raster_change_table(terrain=(base, revised), terrain_vertical_datum="AHD", terrain_difference=difference)
    assert difference.read_bytes() == before
    shifted = _grid(tmp_path / "shifted.tif", [0] * 6, east=501)
    with pytest.raises(ValueError, match="aligned"):
        raster_change_table(
            terrain=(base, shifted), terrain_vertical_datum="AHD", terrain_difference=tmp_path / "invalid.tif"
        )
    assert not (tmp_path / "invalid.tif").exists()
