"""Independent cell controls, including a tile boundary and missing neighbours."""

from pathlib import Path

import fiona
import numpy as np
import pytest
import rasterio
from affine import Affine
from numpy.typing import NDArray
from rasterio.transform import from_origin

from ryan_library.functions.tuflow.grid_review import review_grids


def _grid(
    path: Path,
    data: NDArray[np.float64],
    *,
    shift: float = 0,
    transform: Affine | None = None,
    crs: str = "EPSG:28350",
) -> Path:
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        dtype="float64",
        width=data.shape[1],
        height=data.shape[0],
        count=1,
        transform=transform if transform is not None else from_origin(500000 + shift, 7000000, 1, 1),
        crs=crs,
        nodata=-9999,
    ) as dst:
        dst.write(data, 1)
        dst.write_mask(data != -8888)
    return path


def test_tile_boundary_and_missing_neighbours(tmp_path: Path) -> None:
    data = np.zeros((5, 260))
    data[2, 255] = 4
    data[2, 256] = 1
    data[2, 5] = -3
    data[2, 7] = -8888
    data[2, 8] = -9999
    source = _grid(tmp_path / "grid.tif", data)
    folder = tmp_path / "out"
    review_grids([source], folder, mode="extrema", limit=3, unit="m")
    with rasterio.open(folder / "review.tif") as src:
        contrast, flags = src.read()
        assert np.isnan(contrast[0]).all()
        assert np.isnan(contrast[2, 6:10]).all()
        assert contrast[2, 255] == 3
        assert contrast[2, 5] == -3
        assert np.nansum(flags) == 0
    with pytest.raises(FileExistsError):
        review_grids([source], folder, mode="extrema", limit=1, unit="m")


def test_duration_ties_support_and_changes(tmp_path: Path) -> None:
    a = _grid(tmp_path / "a.tif", np.array([[0.0, 3, 2, -8888]]))
    b = _grid(tmp_path / "b.tif", np.array([[1.0, 3, 0, 5]]))
    c = _grid(tmp_path / "c.tif", np.array([[3.0, 1, 1, 4]]))
    count = review_grids([a, b, c], tmp_path / "dur", mode="duration", limit=1, minutes=[15, 30, 60], unit="m")
    assert count == 3
    style = (tmp_path / "dur/review.qml").read_text(encoding="utf-8")
    assert all(f'label="{value} min"' in style for value in (15, 30, 60))
    with rasterio.open(tmp_path / "dur/review.tif") as src:
        expected = [[60, 15, 15, np.nan], [2, 0, 1, np.nan], [1, 2, 2, np.nan], [3, 3, 3, 2]]
        np.testing.assert_equal(src.read()[:, 0, :], np.array(expected))
    review_grids([a, b], tmp_path / "pair", mode="difference", limit=1, unit="m")
    with rasterio.open(tmp_path / "pair/review.tif") as src:
        np.testing.assert_equal(src.read()[:, 0, :], np.array([[1, 0, -2, np.nan], [0, 0, 1, np.nan], [2, 2, 2, 1]]))


def test_no_support_or_misaligned(tmp_path: Path) -> None:
    a = _grid(tmp_path / "a.tif", np.zeros((2, 2)))
    b = _grid(tmp_path / "b.tif", np.zeros((2, 2)), shift=0.001)
    with pytest.raises(ValueError, match="aligned"):
        review_grids([a, b], tmp_path / "bad", mode="difference", limit=0, unit="m")
    with pytest.raises(ValueError, match="support"):
        review_grids([a], tmp_path / "bad", mode="extrema", limit=0, unit="m")
    assert not (tmp_path / "bad").exists()


def test_checkerboard_separation_masks_and_tile_corner(tmp_path: Path) -> None:
    data = np.zeros((258, 258))
    data[255, 255], data[256, 256] = 5, 6
    data[2:4, 4:6] = [[-5, 1], [0, -4]]  # Opposite parity with separation exactly 4.
    data[8:10, 4:6] = [[0, 100], [0, 100]]  # Step with no alternation.
    data[15, 15] = 100  # Isolated spike with no alternating partner.
    data[20, 20], data[20, 24], data[20, 28] = -8888, -9999, np.inf
    source = _grid(tmp_path / "input.tif", data)
    folder = tmp_path / "out"
    assert review_grids([source], folder, mode="checkerboard", limit=4, unit="m") == 257**2 - 12
    with rasterio.open(folder / "review.tif") as src:
        separation, flags = src.read()
        assert src.descriptions == ("diagonal_separation", "exceeds_limit")
        assert separation[255, 255] == 5
        assert separation[2, 4] == 4
        assert flags[2, 4] == 0
        assert separation[8, 4] == separation[14, 14] == 0
        assert np.isnan(separation[-1, :]).all()
        assert np.isnan(separation[:, -1]).all()
        for col in (20, 24, 28):
            assert np.isnan(separation[19:21, col - 1 : col + 1]).all()
        np.testing.assert_array_equal(np.argwhere(flags == 1), [[255, 255]])
    with fiona.open(folder / "flags.gpkg", layer="checkerboard") as layer:
        assert layer.crs.to_epsg() == 28350
        (flag,) = layer
        assert dict(flag.properties) == {"row": 255, "col": 255, "score": 5.0, "limit": 4.0, "score_unit": "m"}
        assert flag.geometry is not None
        assert flag.geometry.__geo_interface__ == {
            "type": "Polygon",
            "coordinates": [
                [(500255, 6999745), (500255, 6999743), (500257, 6999743), (500257, 6999745), (500255, 6999745)]
            ],
        }


def test_directional_gradients_use_affine_distances_and_keep_valid_pairs(tmp_path: Path) -> None:
    data = np.zeros((258, 258))
    data[255, 255] = 12
    data[255, 10] = -20
    data[2, 2], data[2, 6], data[2, 10] = -8888, -9999, np.inf
    transform = Affine(3, 0, 500000, 4, -10, 7000000)  # Column step length 5 m and row step length 10 m.
    source = _grid(tmp_path / "input.tif", data, transform=transform)
    folder = tmp_path / "out"
    assert review_grids([source], folder, mode="gradient", limit=1.2, unit="m/s") == 258**2 - 4
    with rasterio.open(folder / "review.tif") as src:
        maximum, flags, column, row = src.read()
        assert src.tags()["score_unit"] == "m/s per projected m"
        assert float(src.tags()["column_spacing_m"]) == 5
        assert float(src.tags()["row_spacing_m"]) == 10
        assert src.descriptions == ("max_abs_gradient", "exceeds_limit", "column_gradient", "row_gradient")
        np.testing.assert_equal(column[255, 254:256], [2.4, -2.4])
        np.testing.assert_equal(row[254:256, 255], [1.2, -1.2])
        assert maximum[254, 255] == 1.2
        assert flags[254, 255] == 0
        assert np.isnan(column[:, -1]).all()
        assert np.isnan(row[-1, :]).all()
        assert maximum[-2, -1] == maximum[-1, -2] == 0
        assert np.isnan(maximum[-1, -1])
        for col in (2, 6, 10):
            assert np.isnan(maximum[2, col])
            assert np.isnan(flags[2, col])
            assert np.isnan(column[2, col - 1])
            assert row[2, col - 1] == maximum[2, col - 1] == 0
    with fiona.open(folder / "flags.gpkg", layer="gradient") as layer:
        assert layer.crs.to_epsg() == 28350
        features = {(f.properties["row"], f.properties["col"], f.properties["direction"]): f for f in layer}
        assert {key: feature.properties["score"] for key, feature in features.items()} == {
            (255, 254, "column"): 2.4,
            (255, 255, "column"): -2.4,
            (255, 9, "column"): -4.0,
            (255, 10, "column"): 4.0,
            (254, 10, "row"): -2.0,
            (255, 10, "row"): 2.0,
        }
        flag = features[255, 255, "column"]
        assert flag.properties["limit"] == 1.2
        assert flag.properties["score_unit"] == "m/s per projected m"
        assert flag.geometry is not None
        assert flag.geometry.__geo_interface__ == {
            "type": "LineString",
            "coordinates": [(500766.5, 6998467), (500769.5, 6998471)],
        }


def test_gradient_converts_projected_feet_to_metres_and_writes_empty_layer(tmp_path: Path) -> None:
    source = _grid(
        tmp_path / "input.tif",
        np.array([[0.0, 5.0]]),
        transform=from_origin(1000000, 1000000, 5, 5),
        crs="EPSG:2263",
    )
    folder = tmp_path / "out"
    assert review_grids([source], folder, mode="gradient", limit=4, unit="m") == 1
    with rasterio.open(folder / "review.tif") as src:
        assert src.read(1)[0, 0] == pytest.approx(3937 / 1200)
        assert src.read(2)[0, 0] == 0
    with fiona.open(folder / "flags.gpkg", layer="gradient") as layer:
        assert layer.crs.to_epsg() == 2263
        assert len(layer) == 0


def test_spatial_modes_fail_without_support_or_with_wrong_input_count(tmp_path: Path) -> None:
    source = _grid(tmp_path / "input.tif", np.array([[1.0]]))
    folder = tmp_path / "out"
    for mode in ("checkerboard", "gradient"):
        with pytest.raises(ValueError, match="support"):
            review_grids([source], folder, mode=mode, limit=0, unit="m")
        assert not folder.exists()
        with pytest.raises(ValueError, match="one grid"):
            review_grids([source, source], folder, mode=mode, limit=0, unit="m")
