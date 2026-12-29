from __future__ import annotations

# pyright: reportPrivateUsage=false
from pathlib import Path
from typing import Protocol, cast

import gdal_stage_storage
import numpy as np
import numpy.typing as npt
import pytest
import rasterio
from rasterio.transform import from_origin


class _RasterWriter(Protocol):
    scales: tuple[float, ...]
    offsets: tuple[float, ...]

    def set_band_unit(self, index: int, unit: str) -> None: ...

    def write(self, data: npt.NDArray[np.float32], indexes: int) -> None: ...

    def write_mask(self, mask: npt.NDArray[np.uint8]) -> None: ...

    def close(self) -> None: ...


def _change_working_directory_succeeds(*, target_dir: Path) -> bool:
    del target_dir
    return True


def _write_dem(
    dem_path: Path,
    data: npt.NDArray[np.float32],
    crs: str | None = "EPSG:32750",
    *,
    mask: npt.NDArray[np.uint8] | None = None,
    unit: str | None = None,
    scale: float = 1,
    offset: float = 0,
) -> None:
    destination = cast(
        "_RasterWriter",
        rasterio.open(
            dem_path,
            "w",
            driver="GTiff",
            height=data.shape[0],
            width=data.shape[1],
            count=1,
            dtype=data.dtype,
            crs=crs,
            transform=from_origin(0.0, 10.0, 1.0, 1.0),
            nodata=-9999.0,
        ),
    )
    try:
        destination.write(data, 1)
        if unit is not None:
            destination.set_band_unit(1, unit)
        destination.scales = (scale,)
        destination.offsets = (offset,)
        if mask is not None:
            destination.write_mask(mask)
    finally:
        destination.close()


def test_stage_storage_wrapper_regenerates_a_missing_requested_plot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dem_path = tmp_path / "dem.tif"
    _write_dem(dem_path, np.array([[1.0, 2.0], [2.0, 3.0]], dtype=np.float32))
    csv_path = tmp_path / "volumes_dem.csv"
    png_path = tmp_path / "volumes_dem.png"
    csv_path.write_text("existing CSV from a no-plot run", encoding="utf-8")
    monkeypatch.setattr(gdal_stage_storage, "change_working_directory", _change_working_directory_succeeds)
    args = gdal_stage_storage._parse_cli_arguments([str(tmp_path), "--step", "1"])

    assert gdal_stage_storage.main(args) == 0
    assert csv_path.read_text(encoding="utf-8").startswith("Level (m),Volume (m3)")
    assert png_path.is_file()
