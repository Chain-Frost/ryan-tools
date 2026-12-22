"""Independent cell controls, including a tile boundary and missing neighbours."""

from pathlib import Path

import numpy as np
import pytest
import rasterio
from numpy.typing import NDArray
from rasterio.transform import from_origin

from ryan_library.functions.tuflow.grid_review import review_grids


def _grid(path: Path, data: NDArray[np.float64], *, shift: float = 0) -> Path:
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        dtype="float64",
        width=data.shape[1],
        height=data.shape[0],
        count=1,
        transform=from_origin(500000 + shift, 7000000, 1, 1),
        crs="EPSG:28350",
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
