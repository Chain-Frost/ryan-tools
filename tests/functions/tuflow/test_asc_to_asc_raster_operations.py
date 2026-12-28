"""Focused tests for native ASC_to_ASC-style raster operations."""

from __future__ import annotations

from pathlib import Path
from typing import Protocol, cast

import numpy as np
import numpy.typing as npt
import rasterio
from rasterio.transform import from_origin

from ryan_library.functions.tuflow.asc_to_asc_runner import run_python_raster_job
from ryan_library.orchestrators.tuflow.asc2asc_max_by_search import MaxSearch
from ryan_library.orchestrators.tuflow.asc2asc_max_by_search import discover_max_jobs as discover_search_jobs
from ryan_library.orchestrators.tuflow.asc2asc_mean_then_max_by_search import (
    ParsedRaster,
    discover_max_jobs,
    discover_mean_jobs,
)

NODATA = -9999.0


class _Compression(Protocol):
    name: str


class _RasterWriter(Protocol):
    def write(self, data: npt.NDArray[np.float32 | np.float64], indexes: int) -> None: ...

    def write_mask(self, mask: npt.NDArray[np.uint8]) -> None: ...

    def close(self) -> None: ...


class _RasterReader(Protocol):
    compression: _Compression | None
    crs: object
    dtypes: tuple[str, ...]
    nodata: float
    transform: object

    def read(self, indexes: int) -> npt.NDArray[np.float32]: ...

    def read_masks(self, indexes: int) -> npt.NDArray[np.uint8]: ...

    def tags(self, *, ns: str) -> dict[str, str]: ...

    def close(self) -> None: ...


def _write_raster(
    path: Path,
    values: list[float] | list[list[float]],
    *,
    nodata: float | None = NODATA,
    dtype: str = "float32",
    driver: str = "GTiff",
) -> None:
    data = np.atleast_2d(np.asarray(values, dtype=dtype))
    destination = cast(
        "_RasterWriter",
        rasterio.open(
            path,
            "w",
            driver=driver,
            width=data.shape[1],
            height=data.shape[0],
            count=1,
            dtype=dtype,
            crs="EPSG:28350" if driver == "GTiff" else None,
            transform=from_origin(300000, 7500000, 1, 1),
            nodata=nodata,
        ),
    )
    try:
        destination.write(data, 1)
    finally:
        destination.close()


def _read_raster(path: Path) -> npt.NDArray[np.float32]:
    source = cast("_RasterReader", rasterio.open(path))
    try:
        return source.read(1)
    finally:
        source.close()


def _assert_value_output(path: Path, expected: list[list[float]], masks: list[list[int]], *, nodata: float) -> None:
    source = cast("_RasterReader", rasterio.open(path))
    try:
        np.testing.assert_equal(source.nodata, nodata)
        np.testing.assert_array_equal(source.read(1), expected)
        np.testing.assert_array_equal(source.read_masks(1), masks)
        assert source.transform == from_origin(300000, 7500000, 1, 1)
        assert str(source.crs) == "EPSG:28350"
    finally:
        source.close()


def _parsed_raster(*, tmp_path: Path, result_type: str) -> ParsedRaster:
    path = tmp_path / f"input_{result_type}.tif"
    _write_raster(path, [1.0])
    return ParsedRaster(
        path=path,
        grid_directory=tmp_path,
        scenario="EXG",
        aep="1%AEP",
        duration="60m",
        duration_minutes=60.0,
        tp_number=1,
        result_type=result_type,
        trim_run_code="model_EXG",
        mean_name=f"mean_{result_type}.tif",
        max_name=f"max_{result_type}.tif",
    )


def test_mean_and_max_jobs_use_result_type_nodata_policy(tmp_path: Path) -> None:
    expected_policies = {
        "d_HR_Max": "zero",
        "V_Max": "zero",
        "h_Max": "exclude",
        "h_HR_Max": "exclude",
    }

    for result_type, expected_policy in expected_policies.items():
        mean_jobs, incomplete = discover_mean_jobs(
            rasters=[_parsed_raster(tmp_path=tmp_path, result_type=result_type)],
            output_root=tmp_path / "output",
            expected_tps=frozenset({1}),
        )
        assert not incomplete
        assert mean_jobs[0].job.nodata_policy == expected_policy

        max_jobs = discover_max_jobs(mean_jobs=mean_jobs, output_root=tmp_path / "output")
        assert max_jobs[0][0].nodata_policy == expected_policy


def test_configured_maximum_preserves_output_rounding_collision(tmp_path: Path) -> None:
    first, second, output = (tmp_path / name for name in ("a.tif", "b.tif", "maximum.tif"))
    _write_raster(first, [45, 100, 7], nodata=100)
    _write_raster(second, [99.999999, 11, 9], dtype="float64")

    (job,) = discover_search_jobs(
        search_root=tmp_path, searches=[MaxSearch("configured", "[ab].tif", output.name)], write_source=True
    )
    run_python_raster_job(job=job)

    _assert_value_output(output, [[100, np.nan, 9]], [[255, 0, 255]], nodata=np.nan)
    np.testing.assert_array_equal(_read_raster(tmp_path / "maximum_src.tif"), [[2, 0, 2]])
