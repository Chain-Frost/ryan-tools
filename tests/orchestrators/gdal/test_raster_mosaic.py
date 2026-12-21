"""Test the grouped-mosaic grid checks against real GeoTIFFs."""

# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false

from pathlib import Path

import numpy as np
import pytest
import rasterio
from osgeo import gdal
from rasterio.transform import Affine, from_origin

from ryan_library.orchestrators.gdal.raster_mosaic import create_grouped_mosaics

NO_DATA = -9999.0
CRS = "EPSG:7850"
GRID = from_origin(500_000, 7_000_000, 2, 2)


def _write_tile(
    path: Path,
    values: list[list[float]],
    transform: Affine,
    crs: str | None = CRS,
) -> None:
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        count=1,
        dtype="float32",
        height=len(values),
        width=len(values[0]),
        transform=transform,
        crs=crs,
        nodata=NO_DATA,
    ) as dataset:
        dataset.write(np.asarray(values, dtype=np.float32), 1)


@pytest.mark.parametrize("offset", [2.0, 2.0 + 1e-9])
def test_aligned_mosaic_preserves_overlap_nodata_and_valid_zero(tmp_path: Path, offset: float) -> None:
    _write_tile(tmp_path / "01_A_DEV_d_HR_Max.tif", [[1, 2, 3], [0, 5, 6]], GRID)
    _write_tile(
        tmp_path / "01_B_DEV_d_HR_Max.tif",
        [[9, NO_DATA, 7], [NO_DATA, 0, NO_DATA]],
        from_origin(500_000 + offset, 7_000_000, 2, 2),
    )

    (output,) = create_grouped_mosaics(tmp_path, overview_levels=(2,))

    assert output.name == "merged_01_DEV_d_HR_Max.tif"
    assert output.with_suffix(".tif.ovr").is_file()
    expected = np.asarray([[1, 9, 3, 7], [0, 5, 0, NO_DATA]], dtype=np.float32)
    with rasterio.open(output) as dataset:
        assert dataset.shape == (2, 4)
        assert dataset.transform == GRID
        assert dataset.crs.to_epsg() == 7850
        assert dataset.nodata == NO_DATA
        assert dataset.dtypes == ("float32",)
        assert dataset.overviews(1) == [2]
        np.testing.assert_array_equal(dataset.read(1), expected)
        np.testing.assert_array_equal(dataset.read_masks(1), (expected != NO_DATA) * 255)


@pytest.mark.parametrize(
    ("transform", "crs", "diagnostic"),
    [
        (from_origin(500_003, 7_000_000, 2, 2), CRS, "fractional grid offset.*column offset: 1.5"),
        (from_origin(500_002, 6_999_999, 2, 2), CRS, "fractional grid offset.*row offset: 0.5"),
        (from_origin(500_002, 7_000_000, 1, 2), CRS, "different pixel size"),
        (GRID @ Affine.shear(10), CRS, "without rotation or shear"),
        (GRID, "EPSG:7851", "different coordinate reference system"),
        (GRID, None, "different coordinate reference system"),
    ],
)
def test_misaligned_group_fails_before_any_publication(
    tmp_path: Path, transform: Affine, crs: str | None, diagnostic: str
) -> None:
    values = [[1.0, 2.0, 3.0], [0.0, 5.0, 6.0]]
    _write_tile(tmp_path / "01_A_DEV_d_HR_Max.tif", values, GRID)
    existing, *_ = create_grouped_mosaics(tmp_path, overview_levels=(2,))
    assert existing.with_suffix(".tif.ovr").is_file()
    _write_tile(tmp_path / "02_A_DEV_d_HR_Max.tif", values, GRID)
    _write_tile(tmp_path / "03_A_DEV_d_HR_Max.tif", values, GRID)
    bad_tile = tmp_path / "03_B_DEV_d_HR_Max.tif"
    _write_tile(bad_tile, values, transform, crs)
    before = {path.name: (path.read_bytes(), path.stat().st_mtime_ns) for path in tmp_path.iterdir()}

    with pytest.raises(ValueError, match=diagnostic) as error:
        create_grouped_mosaics(tmp_path, overview_levels=(2,), workers=2, overwrite=True)

    assert str(bad_tile) in str(error.value)
    assert {path.name: (path.read_bytes(), path.stat().st_mtime_ns) for path in tmp_path.iterdir()} == before


def test_explicit_warp_to_target_grid_can_be_mosaicked(tmp_path: Path) -> None:
    shifted = tmp_path / "shifted.tif"
    _write_tile(shifted, [[9, NO_DATA, 7], [NO_DATA, 0, NO_DATA]], from_origin(500_003, 7_000_000, 2, 2))
    aligned = tmp_path / "aligned"
    aligned.mkdir()
    _write_tile(aligned / "01_A_DEV_d_HR_Max.tif", [[1, 2, 3], [0, 5, 6]], GRID)
    with gdal.ExceptionMgr():
        warped = gdal.Warp(
            str(aligned / "01_B_DEV_d_HR_Max.tif"),
            str(shifted),
            dstSRS=CRS,
            outputBounds=(500_002, 6_999_996, 500_008, 7_000_000),
            xRes=2,
            yRes=2,
            resampleAlg="near",
        )
        assert warped is not None
        warped = None

    (output,) = create_grouped_mosaics(aligned, overview_levels=(2,))

    with rasterio.open(output) as dataset:
        assert dataset.transform == GRID
        assert dataset.shape == (2, 4)
        np.testing.assert_array_equal(dataset.read(1), [[1, 9, 3, 7], [0, 5, 0, NO_DATA]])
