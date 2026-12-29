"""Smoke test the consumer profiling import with a synthetic raster."""

# Rasterio does not currently provide complete type information.
# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false

from pathlib import Path

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import LineString

from ryan_library.functions.gdal.profiling import sample_raster_along_line


def _write_raster(path: Path, values: np.ndarray, *, nodata: float = -999.0) -> Path:
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=values.shape[1],
        height=values.shape[0],
        count=1,
        dtype="float64",
        crs="EPSG:28351",
        transform=from_origin(0.0, float(values.shape[0]), 1.0, 1.0),
        nodata=nodata,
    ) as destination:
        destination.write(values.astype(np.float64), 1)
    return path


def test_masked_bilinear_keeps_samples_inside_valid_cells(tmp_path: Path) -> None:
    values = np.array([[1.0, -999.0], [3.0, 5.0]], dtype=np.float64)
    raster = _write_raster(tmp_path / "nodata.tif", values)
    line = LineString(((0.9, 1.5), (0.9, 1.4)))

    _, strict = sample_raster_along_line(line, raster, spacing=0.1, method="bilinear")
    _, masked = sample_raster_along_line(line, raster, spacing=0.1, method="bilinear_masked")
    _, default = sample_raster_along_line(line, raster, spacing=0.1)

    assert np.isnan(strict[0])
    assert masked[0] == pytest.approx(1.0)
    np.testing.assert_array_equal(default, masked)
