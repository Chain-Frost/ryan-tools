"""Independent full-grid checks for windowed row-direction normalization."""

import csv
import hashlib
from pathlib import Path

import numpy as np
import numpy.typing as npt
import pytest
import rasterio
from affine import Affine
from rasterio.shutil import copy as copy_raster

from ryan_library.functions.tuflow.asc_to_asc_raster_operations import compute_stat, source_output_paths
from ryan_library.functions.tuflow.raster_performance import RasterExecutionOptions, RasterOperationTimings
from ryan_library.orchestrators.tuflow.asc2asc_stat_then_max_by_search import (
    FirstStageStatistic,
    run_stat_then_max_workflow,
)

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
def test_mixed_rows_match_independent_arrays(tmp_path: Path, directions: tuple[bool, bool], statistic: str) -> None:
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
        (adjusted_first + adjusted_second) / 2 if statistic == "mean" else np.maximum(adjusted_first, adjusted_second)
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
    with pytest.raises(ValueError, match=r"transform|dimensions|CRS|axis-aligned"):
        compute_stat(
            "max",
            [str(first), str(second)],
            str(output),
            normalize_raster_row_direction=mismatch != "strict",
        )
    assert not output.exists()



@pytest.mark.parametrize("statistic", ["mean", "median"])
def test_normalized_ensemble_stages(tmp_path: Path, statistic: FirstStageStatistic) -> None:
    grids = tmp_path / "results" / "grids"
    grids.mkdir(parents=True)
    output_root = tmp_path / "outputs"
    rows, cols = np.indices((HEIGHT, WIDTH), dtype=np.int32)
    base = (rows * 2 + cols + 4).astype(np.float32)
    values = [
        base,
        base + 8,
        base + np.where(cols % 2 == 0, 20, 0),
        base + np.where(cols % 2 == 0, 24, 2),
    ]
    masks = [np.full(base.shape, 255, dtype=np.uint8) for _ in values]
    for index, mask in enumerate(masks):
        mask[::13, index::11] = 0
        mask[-1, -1] = 0
    paths: list[Path] = []
    for index, (array, mask) in enumerate(zip(values, masks, strict=True)):
        duration = 60 if index < 2 else 120
        tp = index % 2 + 1
        path = grids / f"Model_EXG_01.0p_{duration:05d}m_TP{tp:02d}_V_Max.tif"
        _write(path, array.astype(np.float32), mask, SOUTH if index % 2 == 0 else NORTH, reverse=index % 2 == 0)
        paths.append(path)
    before = {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}

    assert (
        run_stat_then_max_workflow(
            first_stage_statistic=statistic,
            search_root=tmp_path / "results",
            output_root=output_root,
            input_glob="*.tif",
            expected_tps=frozenset({1, 2}),
            scenarios=("EXG",),
            result_types=("V_Max",),
            normalize_raster_row_direction=True,
            write_source=True,
            workers=2,
            cache_mb=8,
            chunk_mb=1,
            memory_budget_mb=512,
            gdal_threads=1,
            use_live_dashboard=False,
        )
        == 0
    )

    stage_values: list[npt.NDArray[np.float64]] = []
    stage_ids: list[npt.NDArray[np.int64]] = []
    stage_valid: list[npt.NDArray[np.bool_]] = []
    for start in (0, 2):
        valid = (masks[start] != 0) | (masks[start + 1] != 0)
        left = np.where(masks[start] != 0, values[start], 0).astype(np.float64)
        right = np.where(masks[start + 1] != 0, values[start + 1], 0).astype(np.float64)
        expected = (left + right) / 2 if statistic == "mean" else np.maximum(left, right)
        ids = np.where(right >= left, start + 2, start + 1).astype(np.int64)
        ids[~valid] = 0
        expected[~valid] = NODATA
        stage_values.append(expected)
        stage_ids.append(ids)
        stage_valid.append(valid)
        duration = 60 if start == 0 else 120
        intermediate = next(
            path
            for path in (output_root / f"{statistic}s").rglob(f"*_{duration:05d}m_*.tif")
            if not path.stem.endswith("_src")
        )
        with rasterio.open(intermediate) as dataset:
            assert dataset.transform == NORTH
            np.testing.assert_array_equal(dataset.read(1), expected)
            np.testing.assert_array_equal(dataset.read_masks(1) != 0, valid)

    any_valid = stage_valid[0] | stage_valid[1]
    second_wins = stage_valid[1] & (~stage_valid[0] | (stage_values[1] > stage_values[0]))
    expected_max = np.where(second_wins, stage_values[1], stage_values[0])
    expected_ids = np.where(second_wins, stage_ids[1], stage_ids[0])
    expected_max[~any_valid] = NODATA
    expected_ids[~any_valid] = 0
    final = next(
        path for path in (output_root / f"max_of_{statistic}s").rglob("*.tif") if not path.stem.endswith("_src")
    )
    with rasterio.open(final) as dataset:
        assert dataset.transform == NORTH
        np.testing.assert_array_equal(dataset.read(1), expected_max)
        np.testing.assert_array_equal(dataset.read_masks(1) != 0, any_valid)
    source_path, legend_path = source_output_paths(str(final))
    with rasterio.open(source_path) as source:
        assert source.transform == NORTH
        np.testing.assert_array_equal(source.read(1), expected_ids)
    with legend_path.open(newline="", encoding="utf-8") as stream:
        legend = list(csv.DictReader(stream))
    assert [Path(entry["source_file"]) for entry in legend] == paths
    assert [int(entry["cell_count"]) for entry in legend] == np.bincount(expected_ids.ravel(), minlength=5)[1:].tolist()
    assert {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in paths} == before
