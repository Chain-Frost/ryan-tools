"""Synthetic co-located horizontal CRS tests; not a field qualification."""

import hashlib
from pathlib import Path

import numpy as np
import pytest
import rasterio
from numpy.typing import NDArray
from rasterio.crs import CRS
from rasterio.transform import from_origin
from rasterio.warp import transform_bounds

from ryan_library.functions.gdal.terrain_mosaic import compose_terrain, require_horizontal_crs


def _write(path: Path, values: NDArray[np.float64], crs: CRS, transform: rasterio.Affine) -> None:
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=values.shape[0],
        width=values.shape[1],
        count=1,
        dtype="float32",
        crs=crs,
        transform=transform,
        nodata=-9999,
    ) as dst:
        dst.write(values.astype(np.float32), 1)


def test_colocated_horizontal_mixed_crs_priority_and_elevations(tmp_path: Path) -> None:
    projected, geographic = CRS.from_epsg(28350), CRS.from_epsg(4326)
    fine, coarse = tmp_path / "fine.tif", tmp_path / "coarse.tif"
    _write(coarse, np.full((100, 100), 123.0), geographic, from_origin(115.0, -31.0, 0.0003, 0.0003))
    west, south, east, north = transform_bounds(geographic, projected, 115.0, -31.03, 115.03, -31.0)
    x, y = round((west + east) / 2) - 50, round((south + north) / 2) + 50
    fine_values = np.full((100, 100), 200.0)
    fine_values[45:55, 45:55] = -9999
    _write(fine, fine_values, projected, from_origin(x, y, 1, 1))
    sources = [fine, coarse]
    before = [hashlib.sha256(path.read_bytes()).hexdigest() for path in sources]
    result = compose_terrain(
        sources,
        target_crs=projected,
        directory=tmp_path / "out",
        resolution_m=1,
        bounds=(x, y - 100, x + 100, y),
    )
    with rasterio.open(result.dem) as dem, rasterio.open(result.source_index) as index:
        assert dem.shape == index.shape == (100, 100)
        assert dem.crs == index.crs == projected
        np.testing.assert_array_equal(index.read(1), np.where(fine_values == -9999, 2, 1))
        np.testing.assert_allclose(dem.read(1), np.where(fine_values == -9999, 123, 200), rtol=0, atol=1e-5)
    assert before == [hashlib.sha256(path.read_bytes()).hexdigest() for path in sources]


@pytest.mark.parametrize("epsg", [4979, 9518])
def test_vertical_or_three_dimensional_crs_requires_explicit_review(epsg: int) -> None:
    with pytest.raises(ValueError, match="two-dimensional horizontal CRS"):
        require_horizontal_crs(CRS.from_epsg(epsg))
