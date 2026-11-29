"""Independent full-grid checks for windowed row-direction normalization."""

from pathlib import Path

import numpy as np
import numpy.typing as npt
import pytest
import rasterio
from affine import Affine
from rasterio.shutil import copy as copy_raster

from ryan_library.functions.tuflow.asc_to_asc_raster_operations import compute_stat
from ryan_library.functions.tuflow.raster_performance import RasterExecutionOptions, RasterOperationTimings

HEIGHT = 259
WIDTH = 317
NODATA = -9999.0
NORTH = Affine(16, 0, 560287, 0, -16, 7483227)
SOUTH = Affine(16, 0, 560287, 0, 16, 7483227 - HEIGHT * 16)


def _write(
    path: Path,
    values: npt.NDArray[np.float32],
    mask: npt.NDArray[np.uint8],
    transform: Affine,
    *,
    crs: str = "EPSG:28350",
    reverse: bool = False,
) -> None:
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=values.shape[1],
        height=values.shape[0],
        count=1,
        dtype="float32",
        transform=transform,
        crs=crs,
        nodata=NODATA,
        tiled=True,
        blockxsize=128,
        blockysize=128,
    ) as dataset:
        dataset.write(values[::-1] if reverse else values, 1)
        dataset.write_mask(mask[::-1] if reverse else mask)


@pytest.mark.parametrize("directions", [(False, True), (True, False), (True, True)])
@pytest.mark.parametrize("statistic", ["mean", "median", "max"])
def test_mixed_rows_match_independent_arrays(
    tmp_path: Path, directions: tuple[bool, bool], statistic: str
) -> None:
    rows, cols = np.indices((HEIGHT, WIDTH), dtype=np.int32)
    first = (rows * 2 + cols + 4).astype(np.float32)
    second = first + np.float32(8)
    first_mask = np.full(first.shape, 255, dtype=np.uint8)
    second_mask = first_mask.copy()
    first_mask[::17, 3::9] = 0
    second_mask[5::11, ::13] = 0
    first_mask[HEIGHT - 1, WIDTH - 1] = 0
    second_mask[HEIGHT - 1, WIDTH - 1] = 0
    paths = [tmp_path / "first.tif", tmp_path / "second.tif"]
    for path, values, mask, reverse in zip(
        paths, [first, second], [first_mask, second_mask], directions, strict=True
    ):
        _write(path, values, mask, SOUTH if reverse else NORTH, reverse=reverse)

    # Qualify the south-up reader against an existing COG layout, including its mask.
    if directions[1]:
        cog = tmp_path / "second_cog.tif"
        copy_raster(paths[1], cog, driver="COG", BLOCKSIZE=128, COMPRESS="DEFLATE")
        paths[1] = cog
        with rasterio.open(cog) as source:
            assert source.transform == SOUTH
            assert source.tags(ns="IMAGE_STRUCTURE")["LAYOUT"] == "COG"

    first_valid = first_mask != 0
    second_valid = second_mask != 0
    any_valid = first_valid | second_valid
    adjusted_first = np.where(first_valid, first, 0)
    adjusted_second = np.where(second_valid, second, 0)
    expected = (
        (adjusted_first + adjusted_second) / 2
        if statistic == "mean"
        else np.maximum(adjusted_first, adjusted_second)
    )
    expected_sources = np.where(adjusted_second >= adjusted_first, 2, 1)
    expected_sources[~any_valid] = 0
    expected[~any_valid] = NODATA

    output = tmp_path / "output.tif"
    measured = RasterOperationTimings()
    compute_stat(
        statistic,
        [str(path) for path in paths],
        str(output),
        nodata_policy="zero",
        mean_value_method="asc_to_asc",
        write_source=True,
        normalize_raster_row_direction=True,
        execution_options=RasterExecutionOptions(chunk_mb=1),
        timings=measured,
    )
    assert measured.windows > 1
    with rasterio.open(output) as result:
        assert result.transform == NORTH
        np.testing.assert_array_equal(result.read(1), expected)
        np.testing.assert_array_equal(result.read_masks(1) != 0, any_valid)
    with rasterio.open(tmp_path / "output_src.tif") as source:
        assert source.transform == NORTH
        np.testing.assert_array_equal(source.read(1), expected_sources)


@pytest.mark.parametrize("mismatch", ["strict", "shift", "rotation", "dimensions", "crs"])
def test_row_direction_rejects_incompatible_grids(tmp_path: Path, mismatch: str) -> None:
    first, second = tmp_path / "first.tif", tmp_path / "second.tif"
    values = np.ones((HEIGHT, WIDTH), dtype=np.float32)
    mask = np.full(values.shape, 255, dtype=np.uint8)
    _write(first, values, mask, NORTH)
    transform = SOUTH
    if mismatch == "shift":
        transform = Affine(16, 0, 560288, 0, 16, SOUTH.f)
    elif mismatch == "rotation":
        transform = Affine(16, 1, 560287, 0, 16, SOUTH.f)
    elif mismatch == "dimensions":
        values, mask = values[:-1], mask[:-1]
    _write(second, values, mask, transform, crs="EPSG:28351" if mismatch == "crs" else "EPSG:28350", reverse=True)
    output = tmp_path / "output.tif"
    with pytest.raises(ValueError, match="transform|dimensions|CRS|axis-aligned"):
        compute_stat(
            "max",
            [str(first), str(second)],
            str(output),
            normalize_raster_row_direction=mismatch != "strict",
        )
    assert not output.exists()
