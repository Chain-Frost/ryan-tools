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

from ryan_library.functions.gdal.stage_storage import compute_stage_storage, find_elevation_bounds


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


def test_compute_stage_storage_for_known_cells(tmp_path: Path) -> None:
    dem_path = tmp_path / "bowl.tif"
    data = np.full((4, 10), -9999.0, dtype=np.float32)
    data[0, 0:5] = 1.0
    data[1, 0:10] = 2.0
    data[2:4, 0:10] = 3.0
    _write_dem(dem_path, data)

    volumes = compute_stage_storage(dem_path, levels=[0.5, 1.5, 2.5, 3.5])

    assert volumes == {0.5: 0.0, 1.5: 2.5, 2.5: 12.5, 3.5: 37.5}
    assert compute_stage_storage(dem_path, levels=[50, 150, 250, 350], level_unit="cm") == volumes
    with pytest.raises(ValueError, match="Incompatible units"):
        compute_stage_storage(dem_path, levels=[1, 2], level_unit="m²")


@pytest.mark.parametrize(
    ("unit", "scale", "offset", "message"),
    [
        ("m", 0.01, 0, "scale 0.01"),
        (None, 1, 1, "offset 1"),
        ("ft", 1, 0, "unit .*received 'ft'"),
        ("cm", 1, 0, "unit .*received 'cm'"),
    ],
)
def test_stage_storage_rejects_incompatible_elevation_metadata(
    tmp_path: Path, unit: str | None, scale: float, offset: float, message: str
) -> None:
    dem_path = tmp_path / "metadata.tif"
    _write_dem(dem_path, np.array([[100]], dtype=np.float32), "EPSG:28350", unit=unit, scale=scale, offset=offset)

    with pytest.raises(ValueError, match=rf"metadata\.tif: band 1.*{message}"):
        find_elevation_bounds(dem_path)
    with pytest.raises(ValueError, match=rf"metadata\.tif: band 1.*{message}"):
        compute_stage_storage(dem_path, [2])

    _write_dem(dem_path, np.array([[1]], dtype=np.float32), "EPSG:28350", unit="metre")
    assert find_elevation_bounds(dem_path) == (1, 1)
    assert compute_stage_storage(dem_path, [2]) == {2: 1}


def test_stage_storage_respects_mask_and_effective_nodata(tmp_path: Path) -> None:
    dem_path = tmp_path / "masked.tif"
    data = np.array([[99, 100, 101, -9999]], dtype=np.float32)
    _write_dem(dem_path, data, mask=np.array([[0, 255, 255, 255]], dtype=np.uint8))

    assert find_elevation_bounds(dem_path) == (100, 101)
    assert compute_stage_storage(dem_path, [102]) == {102: 3}
    # The override replaces the numeric sentinel but cannot restore the masked 99.
    assert find_elevation_bounds(dem_path, nodata_value=101) == (-9999, 100)
    assert compute_stage_storage(dem_path, [102], nodata_value=101) == {102: 10103}


def test_stage_storage_override_replaces_metadata_only_mask(tmp_path: Path) -> None:
    dem_path = tmp_path / "override.tif"
    _write_dem(dem_path, np.array([[-9999, 100]], dtype=np.float32))

    assert find_elevation_bounds(dem_path, nodata_value=100) == (-9999, -9999)
    assert compute_stage_storage(dem_path, [-9998], nodata_value=100) == {-9998: 1}


@pytest.mark.parametrize("value", [-9999, np.nan, 99])
def test_stage_storage_rejects_empty_coverage(tmp_path: Path, value: float) -> None:
    dem_path = tmp_path / "empty.tif"
    mask = np.zeros((2, 2), dtype=np.uint8) if value == 99 else None
    _write_dem(dem_path, np.full((2, 2), value, dtype=np.float32), mask=mask)

    with pytest.raises(ValueError, match="no finite data cells"):
        find_elevation_bounds(dem_path)
    with pytest.raises(ValueError, match="no finite data cells"):
        compute_stage_storage(dem_path, [102])


def test_stage_storage_accepts_valid_dry_dem(tmp_path: Path) -> None:
    dem_path = tmp_path / "dry.tif"
    _write_dem(dem_path, np.full((2, 2), 103, dtype=np.float32))

    assert compute_stage_storage(dem_path, [102]) == {102: 0}


def test_compute_stage_storage_rejects_unsorted_or_duplicate_levels(tmp_path: Path) -> None:
    dem_path = tmp_path / "dem.tif"
    _write_dem(dem_path, np.ones((2, 2), dtype=np.float32))

    with pytest.raises(ValueError, match="strictly increasing"):
        compute_stage_storage(dem_path, levels=[1.0, 1.0])


@pytest.mark.parametrize(
    ("crs", "message"),
    [(None, "CRS metadata"), ("EPSG:4326", "projected metre-based"), ("EPSG:2277", "metre-based DEM coordinates")],
)
def test_compute_stage_storage_rejects_crs_that_cannot_produce_cubic_metres(
    tmp_path: Path, crs: str | None, message: str
) -> None:
    dem_path = tmp_path / "dem.tif"
    _write_dem(dem_path, np.ones((2, 2), dtype=np.float32), crs)

    with pytest.raises(ValueError, match=message):
        compute_stage_storage(dem_path, levels=[1.0, 2.0])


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
