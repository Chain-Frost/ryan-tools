"""Focused tests for native ASC_to_ASC-style raster operations."""

from __future__ import annotations

import csv
from collections.abc import Callable, Iterable
from functools import partial
from pathlib import Path
from typing import Protocol, cast

import numpy as np
import numpy.typing as npt
import pytest
import rasterio
from rasterio.transform import from_origin
from rasterio.windows import Window

from ryan_library.functions import ensemble_settings as params
from ryan_library.functions.tuflow import asc_to_asc_raster_operations as raster_operations
from ryan_library.functions.tuflow.asc_to_asc_raster_operations import compute_stat, flatten_nested_source_provenance
from ryan_library.functions.tuflow.asc_to_asc_runner import RasterOperationJob, run_python_raster_job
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


def _statistic_tags(path: Path) -> dict[str, str]:
    source = cast("_RasterReader", rasterio.open(path))
    try:
        return source.tags(ns="ryan_tools")
    finally:
        source.close()


def _compression(path: Path) -> str | None:
    source = cast("_RasterReader", rasterio.open(path))
    try:
        return None if source.compression is None else source.compression.name
    finally:
        source.close()


def _raster_dtype(path: Path) -> str:
    source = cast("_RasterReader", rasterio.open(path))
    try:
        return source.dtypes[0]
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


@pytest.mark.parametrize(
    ("stat_type", "expected"),
    [("-statMean", [2.0, NODATA]), ("-statMax", [2.0, NODATA])],
)
def test_compute_stat_treats_partial_nodata_as_zero_but_preserves_empty_footprint(
    tmp_path: Path, stat_type: str, expected: list[float]
) -> None:
    first = tmp_path / "first.tif"
    second = tmp_path / "second.tif"
    output = tmp_path / "mean.tif"
    _write_raster(first, [2.0, NODATA])
    _write_raster(second, [NODATA, NODATA])

    compute_stat(stat_type, [str(first), str(second)], str(output), nodata_policy="zero")

    np.testing.assert_array_equal(_read_raster(output), np.asarray([expected], dtype=np.float32))


@pytest.mark.parametrize(
    ("stat_type", "expected"),
    [("-statMean", [104.0, 104.0, NODATA]), ("-statMax", [104.0, 104.0, NODATA])],
)
def test_compute_stat_excludes_nodata_and_preserves_all_nodata(
    tmp_path: Path, stat_type: str, expected: list[float]
) -> None:
    first = tmp_path / "first.tif"
    second = tmp_path / "second.tif"
    output = tmp_path / "mean.tif"
    _write_raster(first, [102.0, NODATA, NODATA])
    _write_raster(second, [104.0, 104.0, NODATA])

    compute_stat(stat_type, [str(first), str(second)], str(output), nodata_policy="exclude")

    np.testing.assert_array_equal(_read_raster(output), np.asarray([expected], dtype=np.float32))


@pytest.mark.parametrize("stat_type", ["max", "min"])
def test_zero_policy_extrema_prefer_valid_source_over_substituted_zero_tie(tmp_path: Path, stat_type: str) -> None:
    invalid = tmp_path / "invalid_duration.tif"
    valid = tmp_path / "valid_duration.tif"
    output = tmp_path / "extremum.tif"
    _write_raster(invalid, [NODATA, NODATA])
    _write_raster(valid, [0.0, NODATA])

    compute_stat(stat_type, [str(invalid), str(valid)], str(output), nodata_policy="zero", write_source=True)

    np.testing.assert_array_equal(_read_raster(output), np.asarray([[0.0, NODATA]], dtype=np.float32))
    np.testing.assert_array_equal(_read_raster(tmp_path / "extremum_src.tif"), [[2, 0]])
    with (tmp_path / "extremum_src_legend.csv").open(encoding="utf-8", newline="") as stream:
        legend = list(csv.DictReader(stream))
    assert [int(item["cell_count"]) for item in legend] == [0, 1]


def test_zero_policy_maximum_keeps_original_tp_provenance_when_invalid_duration_ties(
    tmp_path: Path,
) -> None:
    first_duration = tmp_path / "all_dry_duration.tif"
    second_duration = tmp_path / "wet_duration.tif"
    output = tmp_path / "maximum.tif"
    first_source = tmp_path / "all_dry_duration_src.tif"
    second_source = tmp_path / "wet_duration_src.tif"
    original_dry = tmp_path / "dry_tp.tif"
    original_wet = tmp_path / "wet_tp.tif"

    _write_raster(first_duration, [NODATA])
    _write_raster(second_duration, [0.0])
    _write_raster(first_source, [0.0])
    _write_raster(second_source, [1.0])
    _write_raster(original_dry, [NODATA])
    _write_raster(original_wet, [0.0])

    compute_stat(
        "max", [str(first_duration), str(second_duration)], str(output), nodata_policy="zero", write_source=True
    )
    np.testing.assert_array_equal(_read_raster(tmp_path / "maximum_src.tif"), [[2]])

    flatten_nested_source_provenance(
        output_file=str(output),
        nested_source_files=[str(first_source), str(second_source)],
        original_input_groups=[[str(original_dry)], [str(original_wet)]],
    )

    np.testing.assert_array_equal(_read_raster(output), [[0.0]])
    np.testing.assert_array_equal(_read_raster(tmp_path / "maximum_src.tif"), [[2]])
    with (tmp_path / "maximum_src_legend.csv").open(encoding="utf-8", newline="") as stream:
        legend = list(csv.DictReader(stream))
    assert [int(row["cell_count"]) for row in legend] == [0, 1]


@pytest.mark.parametrize("internal", [True, False])
@pytest.mark.parametrize("masked", ["first", "second", "both"])
@pytest.mark.parametrize(
    ("change", "nowetdry", "combine_wd"),
    [(False, False, False), (False, False, True), (False, True, False), (True, False, False)],
)
def test_diff_preserves_unknown_coverage(
    tmp_path: Path, internal: bool, masked: str, change: bool, nowetdry: bool, combine_wd: bool
) -> None:
    first, second, output = (tmp_path / name for name in ("first.tif", "second.tif", "diff.tif"))
    _write_raster(first, [10.125, NODATA, 4, 7, NODATA, 4])
    _write_raster(second, [10, 5, NODATA, 6, 5, NODATA])
    for side, path in (("first", first), ("second", second)):
        if masked not in (side, "both"):
            continue
        with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=internal):
            writer = cast("_RasterWriter", rasterio.open(path, "r+"))
            try:
                writer.write_mask(np.array([[0, 0, 0, 255, 255, 255]], dtype=np.uint8))
            finally:
                writer.close()
        assert path.with_suffix(".tif.msk").exists() != internal

    raster_operations.compute_diff(
        str(first), str(second), str(output), change=change, nowetdry=nowetdry, combine_wd=combine_wd
    )
    # Only the last two cells are known dry transitions. Masked cells are unknown even in change mode.
    transitions = [-5, 4] if change else ([-99, 99] if combine_wd else [NODATA, NODATA])
    np.testing.assert_array_equal(_read_raster(output), [[NODATA, NODATA, NODATA, 1, *transitions]])
    classes = tmp_path / "diff_wd.tif"
    if change or nowetdry or combine_wd:
        assert not classes.exists()
    else:
        np.testing.assert_array_equal(_read_raster(classes), [[NODATA, NODATA, NODATA, NODATA, -99, 99]])


def test_compute_stat_honours_explicit_band_masks(tmp_path: Path) -> None:
    """An internal validity mask may exclude finite pixels, even without a sentinel hit."""
    first = tmp_path / "first.tif"
    second = tmp_path / "second.tif"
    output = tmp_path / "masked_mean.tif"
    _write_raster(first, [2.0, 6.0, 90.0])
    _write_raster(second, [4.0, 8.0, 100.0])

    for path, valid in (
        (first, [255, 0, 0]),
        (second, [255, 255, 0]),
    ):
        dataset = cast("_RasterWriter", rasterio.open(path, "r+"))
        try:
            dataset.write_mask(np.asarray([valid], dtype=np.uint8))
        finally:
            dataset.close()

    compute_stat(
        "mean",
        [str(first), str(second)],
        str(output),
        nodata_policy="zero",
        mean_value_method="arithmetic",
        write_source=True,
    )

    np.testing.assert_array_equal(_read_raster(output), np.asarray([[3.0, 4.0, NODATA]], dtype=np.float32))
    source = cast("_RasterReader", rasterio.open(output))
    try:
        np.testing.assert_array_equal(source.read_masks(1), np.asarray([[255, 255, 0]], dtype=np.uint8))
    finally:
        source.close()
    np.testing.assert_array_equal(
        _read_raster(tmp_path / "masked_mean_src.tif"), np.asarray([[2, 2, 0]], dtype=np.int32)
    )
    with (tmp_path / "masked_mean_src_legend.csv").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.reader(stream))
    assert [row[2] for row in rows[1:]] == ["0", "2"]


def test_mean_then_max_preserves_nodata_and_counts_flattened_original_sources(tmp_path: Path) -> None:
    """Both stages preserve the outside footprint while accepting a dry/wet TP mixture."""
    input_groups: list[tuple[Path, ...]] = []
    mean_paths: list[Path] = []
    for duration, arrays in (
        ("00030m", ([NODATA, 6.0, 5.0, NODATA], [NODATA, NODATA, 9.0, NODATA])),
        ("00060m", ([NODATA, 4.0, 3.0, NODATA], [NODATA, 8.0, 3.0, NODATA])),
    ):
        input_group: list[Path] = []
        for tp, values in enumerate(arrays, start=1):
            input_path = tmp_path / f"{duration}_TP{tp:02d}.tif"
            _write_raster(input_path, values)
            input_group.append(input_path)
        input_groups.append(tuple(input_group))

        mean_path = tmp_path / f"{duration}_TPMean.tif"
        mean_paths.append(mean_path)
        run_python_raster_job(
            job=RasterOperationJob(
                label=f"{duration} mean",
                operation="-statMean",
                input_files=tuple(input_group),
                output_file=mean_path,
                nodata_policy="zero",
                mean_value_method="asc_to_asc",
                write_source=True,
            )
        )
        with (tmp_path / f"{duration}_TPMean_src_legend.csv").open(encoding="utf-8", newline="") as stream:
            mean_legend = list(csv.DictReader(stream))
        assert [int(row["cell_count"]) for row in mean_legend] == [1, 1]

    np.testing.assert_array_equal(
        _read_raster(mean_paths[0]), np.asarray([[NODATA, 3.0, 7.0, NODATA]], dtype=np.float32)
    )
    np.testing.assert_array_equal(
        _read_raster(mean_paths[1]), np.asarray([[NODATA, 6.0, 3.0, NODATA]], dtype=np.float32)
    )

    maximum = tmp_path / "TPMean_DurMax.tif"
    run_python_raster_job(
        job=RasterOperationJob(
            label="max of means",
            operation="-statMax",
            input_files=tuple(mean_paths),
            output_file=maximum,
            nodata_policy="zero",
            write_source=True,
            original_input_groups=tuple(input_groups),
        )
    )

    np.testing.assert_array_equal(_read_raster(maximum), np.asarray([[NODATA, 6.0, 7.0, NODATA]], dtype=np.float32))
    np.testing.assert_array_equal(
        _read_raster(tmp_path / "TPMean_DurMax_src.tif"), np.asarray([[0, 4, 2, 0]], dtype=np.int32)
    )
    with (tmp_path / "TPMean_DurMax_src_legend.csv").open(encoding="utf-8", newline="") as stream:
        maximum_legend = list(csv.DictReader(stream))
    assert [int(row["source_id"]) for row in maximum_legend] == [1, 2, 3, 4]
    assert [int(row["cell_count"]) for row in maximum_legend] == [0, 1, 0, 1]
    assert sum(int(row["cell_count"]) for row in maximum_legend) == 2
    assert [Path(row["source_file"]) for row in maximum_legend] == [
        path.resolve() for group in input_groups for path in group
    ]


def test_compute_stat_can_write_arithmetic_mean(tmp_path: Path) -> None:
    first = tmp_path / "first.tif"
    second = tmp_path / "second.tif"
    output = tmp_path / "mean.tif"
    _write_raster(first, [2.0, 10.0])
    _write_raster(second, [4.0, 14.0])

    compute_stat(
        "-statMean",
        [str(first), str(second)],
        str(output),
        mean_value_method="arithmetic",
    )

    np.testing.assert_array_equal(_read_raster(output), np.asarray([[3.0, 12.0]], dtype=np.float32))
    assert _statistic_tags(output) == {
        "statistic": "arithmetic_mean",
        "value_method": "arithmetic_mean",
        "source_selection": "none",
        "ties": "higher_value_then_first_input",
        "nodata_policy": "require_all",
    }


def test_compute_stat_can_use_asc_to_asc_mean_selection(tmp_path: Path) -> None:
    first = tmp_path / "first.tif"
    second = tmp_path / "second.tif"
    third = tmp_path / "third.tif"
    output = tmp_path / "mean.tif"
    _write_raster(first, [0.0, 3.0])
    _write_raster(second, [4.0, 3.0])
    _write_raster(third, [11.0, 9.0])

    compute_stat(
        "-statMean",
        [str(first), str(second), str(third)],
        str(output),
        mean_value_method="asc_to_asc",
        write_source=True,
    )

    # ASC_to_ASC writes the arithmetic mean while its source raster identifies
    # the lowest contributing value at or above that mean.
    np.testing.assert_array_equal(_read_raster(output), np.asarray([[5.0, 5.0]], dtype=np.float32))
    np.testing.assert_array_equal(_read_raster(tmp_path / "mean_src.tif"), np.asarray([[3, 3]], dtype=np.int32))
    assert _statistic_tags(output) == {
        "statistic": "arithmetic_mean",
        "value_method": "arithmetic_mean",
        "source_selection": "lowest_value_at_or_above_mean",
        "ties": "first_input_with_selected_value",
        "nodata_policy": "require_all",
    }


def test_compute_stat_uses_upper_median_for_even_contributors(tmp_path: Path) -> None:
    inputs: list[str] = []
    for index, values in enumerate([[1.0, 3.0], [3.0, 3.0], [7.0, 3.0], [9.0, 9.0]], start=1):
        input_path = tmp_path / f"input_{index}.tif"
        _write_raster(input_path, values)
        inputs.append(str(input_path))
    output = tmp_path / "median.tif"

    compute_stat("-statMedian", inputs, str(output), write_source=True)

    np.testing.assert_array_equal(_read_raster(output), [[7.0, 3.0]])
    # The tied value in the second cell keeps the contributor at the selected rank.
    np.testing.assert_array_equal(_read_raster(tmp_path / "median_src.tif"), [[3, 3]])
    assert _statistic_tags(output) == {
        "statistic": "upper_median",
        "value_method": "upper_middle_value",
        "source_selection": "upper_middle_rank",
        "ties": "stable_input_order_at_selected_rank",
        "nodata_policy": "require_all",
    }
    assert not list(tmp_path.glob("*.aux.xml"))


def test_lower_median_preserves_mask_and_selects_stable_source(tmp_path: Path) -> None:
    inputs: list[str] = []
    for index, values in enumerate(
        [
            [1.0, 3.0, 9.0, -9999.0],
            [3.0, 3.0, 7.0, -9999.0],
            [7.0, 3.0, -9999.0, -9999.0],
            [9.0, 9.0, -9999.0, -9999.0],
        ],
        start=1,
    ):
        input_path = tmp_path / f"input_{index}.tif"
        _write_raster(input_path, values)
        inputs.append(str(input_path))
    output = tmp_path / "median.tif"

    compute_stat("median_lower", inputs, str(output), nodata_policy="exclude", write_source=True)

    np.testing.assert_array_equal(_read_raster(output), [[3.0, 3.0, 7.0, -9999.0]])
    np.testing.assert_array_equal(_read_raster(tmp_path / "median_src.tif"), [[2, 2, 2, 0]])
    assert _statistic_tags(output) == {
        "statistic": "lower_median",
        "value_method": "lower_middle_value",
        "source_selection": "lower_middle_rank",
        "ties": "stable_input_order_at_selected_rank",
        "nodata_policy": "exclude",
    }


def test_compute_stat_writes_source_ids_and_legend(tmp_path: Path) -> None:
    first = tmp_path / "first.tif"
    second = tmp_path / "second.tif"
    third = tmp_path / "third.tif"
    output = tmp_path / "maximum.tif"
    _write_raster(first, [5.0, NODATA, 8.0])
    _write_raster(second, [9.0, 4.0, 8.0])
    _write_raster(third, [7.0, 6.0, NODATA])

    compute_stat(
        "-statMax",
        [str(first), str(second), str(third)],
        str(output),
        nodata_policy="exclude",
        write_source=True,
    )

    np.testing.assert_array_equal(_read_raster(output), np.asarray([[9.0, 6.0, 8.0]], dtype=np.float32))
    np.testing.assert_array_equal(_read_raster(tmp_path / "maximum_src.tif"), np.asarray([[2, 3, 1]], dtype=np.int32))
    with (tmp_path / "maximum_src_legend.csv").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.reader(stream))
    assert rows == [
        ["source_id", "source_file", "cell_count"],
        ["1", str(first.resolve()), "1"],
        ["2", str(second.resolve()), "1"],
        ["3", str(third.resolve()), "1"],
    ]


def test_compute_stat_source_ids_follow_closest_mean_and_nodata_policy(tmp_path: Path) -> None:
    first = tmp_path / "first.tif"
    second = tmp_path / "second.tif"
    third = tmp_path / "third.tif"
    output = tmp_path / "mean.tif"
    _write_raster(first, [2.0, NODATA, NODATA])
    _write_raster(second, [4.0, 4.0, NODATA])
    _write_raster(third, [10.0, 8.0, NODATA])

    compute_stat(
        "mean",
        [str(first), str(second), str(third)],
        str(output),
        nodata_policy="exclude",
        write_source=True,
    )

    # 4 is nearest to 16/3; the equal-distance 4/8 tie selects the higher value.
    np.testing.assert_array_equal(_read_raster(output), np.asarray([[4.0, 8.0, NODATA]], dtype=np.float32))
    np.testing.assert_array_equal(_read_raster(tmp_path / "mean_src.tif"), np.asarray([[2, 3, 0]], dtype=np.int32))
    assert _statistic_tags(output) == {
        "statistic": "arithmetic_mean",
        "value_method": "nearest_contributing_value",
        "source_selection": "nearest_to_mean",
        "ties": "higher_value_then_first_input",
        "nodata_policy": "exclude",
    }


def test_aaigrid_mean_keeps_single_file_output(tmp_path: Path) -> None:
    input_path = tmp_path / "input.asc"
    output = tmp_path / "mean.asc"
    _write_raster(input_path, [3.0, 5.0], driver="AAIGrid")
    initial_files = set(tmp_path.iterdir())

    compute_stat("mean", [str(input_path)], str(output))

    np.testing.assert_array_equal(_read_raster(output), [[3.0, 5.0]])
    assert _statistic_tags(output) == {}
    assert set(tmp_path.iterdir()) == initial_files | {output}


def test_compute_stat_does_not_write_source_outputs_by_default(tmp_path: Path) -> None:
    input_path = tmp_path / "input.tif"
    output = tmp_path / "minimum.tif"
    _write_raster(input_path, [3.0])

    compute_stat("min", [str(input_path)], str(output))

    assert output.is_file()
    assert not (tmp_path / "minimum_src.tif").exists()
    assert not (tmp_path / "minimum_src_legend.csv").exists()


def test_native_geotiff_outputs_use_tuflow_compression_by_default(tmp_path: Path) -> None:
    first = tmp_path / "first.tif"
    second = tmp_path / "second.tif"
    output = tmp_path / "maximum.tif"
    _write_raster(first, [1.0, 4.0])
    _write_raster(second, [3.0, 2.0])
    assert _compression(first) is None

    compute_stat("max", [str(first), str(second)], str(output), write_source=True)

    assert _compression(output) == "deflate"
    assert _compression(tmp_path / "maximum_src.tif") == "deflate"
    assert _raster_dtype(tmp_path / "maximum_src.tif") == "uint8"


def test_explicit_creation_options_override_tuflow_compression_defaults(tmp_path: Path) -> None:
    input_path = tmp_path / "input.tif"
    output = tmp_path / "minimum.tif"
    _write_raster(input_path, [3.0])

    compute_stat("min", [str(input_path)], str(output), extra_args=["-co", "COMPRESS=LZW"])

    assert _compression(output) == "lzw"


def test_flatten_nested_source_provenance_links_to_original_rasters(tmp_path: Path) -> None:
    originals = [
        tmp_path / name for name in ("duration1_tp1.tif", "duration1_tp2.tif", "duration2_tp1.tif", "duration2_tp2.tif")
    ]
    for index, original in enumerate(originals, start=1):
        _write_raster(original, [float(index)])

    final_output = tmp_path / "maximum.tif"
    final_source = tmp_path / "maximum_src.tif"
    first_mean_source = tmp_path / "mean_duration1_src.tif"
    second_mean_source = tmp_path / "mean_duration2_src.tif"
    _write_raster(final_source, [1.0, 2.0, 2.0, 0.0])
    _write_raster(first_mean_source, [2.0, 1.0, 1.0, 0.0])
    _write_raster(second_mean_source, [1.0, 2.0, 0.0, 0.0])

    flatten_nested_source_provenance(
        output_file=str(final_output),
        nested_source_files=[str(first_mean_source), str(second_mean_source)],
        original_input_groups=[
            [str(originals[0]), str(originals[1])],
            [str(originals[2]), str(originals[3])],
        ],
    )

    np.testing.assert_array_equal(_read_raster(final_source), np.asarray([[2, 4, 0, 0]], dtype=np.int32))
    assert _compression(final_source) == "deflate"
    assert _raster_dtype(final_source) == "uint8"
    with (tmp_path / "maximum_src_legend.csv").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.reader(stream))
    assert rows == [
        ["source_id", "source_file", "cell_count"],
        *[
            [str(index), str(path.resolve()), str([0, 1, 0, 1][index - 1])]
            for index, path in enumerate(originals, start=1)
        ],
    ]


@pytest.mark.parametrize(
    ("maximum_source_id", "expected_dtype"),
    [(1, "uint8"), (255, "uint8"), (256, "uint16"), (65535, "uint16"), (65536, "uint32")],
)
def test_source_index_dtype_preserves_all_source_ids(maximum_source_id: int, expected_dtype: str) -> None:
    # Keep the adaptive encoding helper private to the library module.
    select_dtype = cast("Callable[[int], str]", getattr(raster_operations, "_source_index_dtype"))  # noqa: B009
    assert select_dtype(maximum_source_id) == expected_dtype


def test_flattened_source_raster_uses_effective_lossless_compression(tmp_path: Path) -> None:
    """A large uniform source-ID grid must not be emitted as an uncompressed TIFF."""
    size = 512
    source = tmp_path / "max_src.tif"
    nested = tmp_path / "mean_src.tif"
    original = tmp_path / "tp01.tif"
    final_output = tmp_path / "max.tif"
    data = np.ones((size, size), dtype=np.float32)
    for path in (source, nested, original):
        dataset = cast(
            "_RasterWriter",
            rasterio.open(
                path,
                "w",
                driver="GTiff",
                width=size,
                height=size,
                count=1,
                dtype="float32",
                transform=from_origin(0.0, float(size), 1.0, 1.0),
                nodata=NODATA,
            ),
        )
        try:
            dataset.write(data, 1)
        finally:
            dataset.close()

    flatten_nested_source_provenance(
        output_file=str(final_output),
        nested_source_files=[str(nested)],
        original_input_groups=[[str(original)]],
        source_output_file=str(source),
    )

    assert _compression(source) == "deflate"
    assert _raster_dtype(source) == "uint8"
    np.testing.assert_array_equal(_read_raster(source), np.ones((size, size), dtype=np.uint8))
    assert source.stat().st_size < 50_000
    with (tmp_path / "max_src_legend.csv").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert rows[0]["cell_count"] == str(size * size)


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


@pytest.mark.parametrize("internal", [True, False])
@pytest.mark.parametrize("reverse", [True, False])
def test_max_excludes_masked_contributors_independently(tmp_path: Path, internal: bool, reverse: bool) -> None:
    first, second, output = (tmp_path / name for name in ("first.tif", "second.tif", "maximum.tif"))
    _write_raster(first, [100, 103, 200, NODATA, 100, NODATA, -1, -3, NODATA])
    _write_raster(second, [100.125, 102.75, 200, 40, NODATA, NODATA, -7, -5, NODATA])
    with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=internal):
        writer = cast("_RasterWriter", rasterio.open(first, "r+"))
        try:
            # The last pixel is marked valid but still contains numeric NoData.
            writer.write_mask(np.array([[255, 0, 255, 0, 0, 0, 0, 255, 255]], dtype=np.uint8))
        finally:
            writer.close()
    assert first.with_suffix(".tif.msk").exists() != internal

    inputs = [str(first), str(second)]
    raster_operations.compute_max(inputs[::-1] if reverse else inputs, str(output))

    np.testing.assert_array_equal(_read_raster(output), [[100.125, 102.75, 200, 40, NODATA, NODATA, -7, -3, NODATA]])


@pytest.mark.parametrize("nodata", [0.0, -500.0, None])
@pytest.mark.parametrize("reverse", [False, True])
def test_max_preserves_colliding_values_and_reencodes_earlier_windows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, nodata: float | None, reverse: bool
) -> None:
    first, second, output, repeated = (tmp_path / name for name in ("a.tif", "b.tif", "maximum.tif", "repeated.tif"))
    sentinel = NODATA if nodata is None else nodata
    missing = np.nan if nodata is None else nodata
    other_nodata = -8888.0
    _write_raster(
        first, [[12, missing, missing], [sentinel - 2, missing, missing], [3, missing, missing]], nodata=nodata
    )
    _write_raster(
        second,
        [[other_nodata, other_nodata, 7], [sentinel, sentinel, other_nodata], [9, 2, other_nodata]],
        nodata=other_nodata,
    )
    original_chunk_windows = raster_operations._chunk_windows  # pyright: ignore[reportPrivateUsage]

    def one_row_windows(
        dataset: raster_operations._RasterDataset,  # pyright: ignore[reportPrivateUsage]
        num_datasets: int = 1,
        **_options: int,
    ) -> Iterable[tuple[tuple[int, int], Window]]:
        return original_chunk_windows(dataset, num_datasets, memory_limit_mb=0)

    monkeypatch.setattr(raster_operations, "_chunk_windows", one_row_windows)
    inputs = [str(first), str(second)]
    raster_operations.compute_max(inputs[::-1] if reverse else inputs, str(output))

    output_nodata = other_nodata if reverse else np.nan
    values = [[12, output_nodata, 7], [sentinel, sentinel, output_nodata], [9, 2, output_nodata]]
    masks = [[255, 0, 255], [255, 255, 0], [255, 255, 0]]
    _assert_value_output(output, values, masks, nodata=output_nodata)
    compute_stat("max", [str(output)], str(repeated))
    repeated_nodata = NODATA if not reverse and nodata is not None else output_nodata
    repeated_values = [[12, repeated_nodata, 7], [sentinel, sentinel, repeated_nodata], [9, 2, repeated_nodata]]
    _assert_value_output(repeated, repeated_values, masks, nodata=repeated_nodata)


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


@pytest.mark.parametrize("dtype", [np.float32, np.float64])
def test_max_preserves_near_sentinel_value_hidden_by_gdal_mask(
    tmp_path: Path, dtype: type[np.float32] | type[np.float64]
) -> None:
    first, second, output = (tmp_path / name for name in ("a.tif", "b.tif", "maximum.tif"))
    near_sentinel = float(np.nextafter(dtype(NODATA), dtype(np.inf)))
    _write_raster(first, [NODATA, NODATA], dtype=np.dtype(dtype).name)
    _write_raster(second, [near_sentinel, -99], nodata=-99, dtype=np.dtype(dtype).name)

    raster_operations.compute_max([str(first), str(second)], str(output))

    _assert_value_output(output, [[near_sentinel, np.nan]], [[255, 0]], nodata=np.nan)


@pytest.mark.parametrize(("nodata", "value", "expected"), [(0.0, 1e-8, 0.0), (NODATA, 2.0, 2.0)])
def test_max_uses_actual_dtype_for_nbits16(tmp_path: Path, nodata: float, value: float, expected: float) -> None:
    first, second, output = (tmp_path / name for name in ("a.tif", "b.tif", "maximum.tif"))
    _write_raster(first, [nodata, nodata], nodata=nodata)
    _write_raster(second, [value, -8888], nodata=-8888)

    raster_operations.compute_max([str(first), str(second)], str(output), extra_args=["-co", "NBITS=16"])

    _assert_value_output(output, [[expected, np.nan]], [[255, 0]], nodata=np.nan)


@pytest.mark.parametrize("method", ["arithmetic", "asc_to_asc"])
def test_calculated_mean_can_equal_input_nodata(tmp_path: Path, method: raster_operations.MeanValueMethod) -> None:
    first, second, output = (tmp_path / name for name in ("a.tif", "b.tif", "mean.tif"))
    _write_raster(first, [2, 0], nodata=0)
    _write_raster(second, [-2, NODATA])

    compute_stat("mean", [str(first), str(second)], str(output), mean_value_method=method, write_source=True)

    _assert_value_output(output, [[0, np.nan]], [[255, 0]], nodata=np.nan)
    np.testing.assert_array_equal(_read_raster(tmp_path / "mean_src.tif"), [[1, 0]])


@pytest.mark.parametrize("change", [False, True])
def test_numeric_difference_can_equal_input_nodata(tmp_path: Path, change: bool) -> None:
    first, second, output = (tmp_path / name for name in ("a.tif", "b.tif", "diff.tif"))
    _write_raster(first, [2, 0], nodata=0)
    _write_raster(second, [2, NODATA])

    raster_operations.compute_diff(str(first), str(second), str(output), change=change, nowetdry=True)

    _assert_value_output(output, [[0, np.nan]], [[255, 0]], nodata=np.nan)


@pytest.mark.parametrize("combine", [False, True])
@pytest.mark.parametrize("sentinel", [-99.0, 99.0])
def test_wet_dry_class_can_equal_input_nodata(tmp_path: Path, combine: bool, sentinel: float) -> None:
    first, second, output = (tmp_path / name for name in ("a.tif", "b.tif", "diff.tif"))
    _write_raster(first, [sentinel, 5, sentinel, 5], nodata=sentinel)
    _write_raster(second, [2, NODATA, NODATA, 3])

    raster_operations.compute_diff(str(first), str(second), str(output), combine_wd=combine)

    if combine:
        _assert_value_output(output, [[-99, 99, np.nan, 2]], [[255, 255, 0, 255]], nodata=np.nan)
    else:
        _assert_value_output(output, [[sentinel, sentinel, sentinel, 2]], [[0, 0, 0, 255]], nodata=sentinel)
        _assert_value_output(tmp_path / "diff_wd.tif", [[-99, 99, np.nan, np.nan]], [[255, 255, 0, 0]], nodata=np.nan)


@pytest.mark.parametrize("blocked", [False, True])
def test_max_replaces_prior_mask_and_pam_nodata(tmp_path: Path, blocked: bool) -> None:
    first, second, output = (tmp_path / name for name in ("a.tif", "b.tif", "maximum.tif"))
    _write_raster(first, [-2, 0], nodata=0)
    _write_raster(second, [0, NODATA])
    _write_raster(output, [5, 6])
    with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=False):
        writer = cast("_RasterWriter", rasterio.open(output, "r+"))
        try:
            writer.write_mask(np.array([[0, 255]], dtype=np.uint8))
        finally:
            writer.close()
    mask = output.with_suffix(".tif.msk")
    pam = output.with_suffix(".tif.aux.xml")
    pam.write_text('<PAMDataset><PAMRasterBand band="1"><NoDataValue>0</NoDataValue></PAMRasterBand></PAMDataset>')
    _assert_value_output(output, [[5, 6]], [[0, 255]], nodata=0)

    if blocked:
        output.with_suffix(".tif.ovr").mkdir()
        with pytest.raises(IsADirectoryError, match="Raster sidecar path"):
            raster_operations.compute_max([str(first), str(second)], str(output))
        _assert_value_output(output, [[5, 6]], [[0, 255]], nodata=0)
        assert mask.is_file()
        assert pam.is_file()
        assert not list(tmp_path.glob(".*.tmp.tif*"))
        return

    raster_operations.compute_max([str(first), str(second)], str(output))

    _assert_value_output(output, [[0, np.nan]], [[255, 0]], nodata=np.nan)
    assert not mask.exists()
    assert not pam.exists()


@pytest.mark.parametrize("product", ["src", "wd"])
def test_companion_sidecar_directory_preserves_previous_outputs(tmp_path: Path, product: str) -> None:
    first, second, output = (tmp_path / name for name in ("a.tif", "b.tif", "result.tif"))
    companion = output.with_name(f"result_{product}.tif")
    _write_raster(first, [2, 0], nodata=0)
    _write_raster(second, [2, NODATA])
    _write_raster(output, [5, 6])
    _write_raster(companion, [1, 2])
    before = (output.read_bytes(), companion.read_bytes())
    companion.with_suffix(".tif.aux.xml").mkdir()
    operation = (
        partial(compute_stat, "max", [str(first), str(second)], str(output), write_source=True)
        if product == "src"
        else partial(raster_operations.compute_diff, str(first), str(second), str(output))
    )

    with pytest.raises(IsADirectoryError, match="Raster sidecar path"):
        operation()

    assert (output.read_bytes(), companion.read_bytes()) == before
    assert not (tmp_path / "result_src_legend.csv").exists()
    assert not list(tmp_path.glob(".*.tmp.tif*"))


@pytest.mark.parametrize("statistic", list(params.STAT))
@pytest.mark.parametrize("representative", list(params.REP))
@pytest.mark.parametrize("nodata_policy", ["zero", "exclude"])
def test_independent_raster_choices_match_scalar_selection(
    tmp_path: Path,
    statistic: params.STAT,
    representative: params.REP,
    nodata_policy: raster_operations.NodataPolicy,
) -> None:
    # Columns exercise middle and distance ties, duplicate values, empty cells,
    # and policy-dependent populations with both missing and genuine zeroes.
    contributors = [
        [0.0, 10.0, NODATA, NODATA, NODATA, 3.0],
        [4.0, 10.0, 0.0, NODATA, 0.1, 3.0],
        [8.0, 11.0, 0.0, NODATA, 0.1, 6.0],
        [12.0, 11.0, 8.0, NODATA, 0.1, NODATA],
    ]
    inputs = [tmp_path / f"input_{index}.tif" for index in range(len(contributors))]
    for path, values in zip(inputs, contributors, strict=True):
        _write_raster(path, values, dtype="float64")
    output = tmp_path / "statistic.tif"
    representative_output = tmp_path / "representative.tif"
    selection = params.Policy(statistic, representative, params.RANK.STATISTIC)
    compute_stat(
        "mean",
        [str(path) for path in inputs],
        str(output),
        nodata_policy=nodata_policy,
        write_source=True,
        selection=selection,
        representative_output_file=str(representative_output) if representative is not params.REP.NONE else None,
    )
    expected_statistics: list[float] = []
    expected_representatives: list[float] = []
    expected_source_ids: list[int] = []
    for column in zip(*contributors, strict=True):
        if all(value == NODATA for value in column):
            expected_statistics.append(NODATA)
            expected_representatives.append(NODATA)
            expected_source_ids.append(0)
            continue
        eligible = [
            (source_id, 0.0 if value == NODATA else value)
            for source_id, value in enumerate(column, 1)
            if value != NODATA or nodata_policy == "zero"
        ]
        summary = selection.summarise([value for _, value in eligible])
        expected_statistics.append(summary.value)
        expected_representatives.append(NODATA if summary.selected_value is None else summary.selected_value)
        expected_source_ids.append(0 if summary.index is None else eligible[summary.index][0])

    np.testing.assert_allclose(_read_raster(output)[0], expected_statistics, rtol=1e-14)
    source_path, legend_path = raster_operations.source_output_paths(str(output))
    if representative is params.REP.NONE:
        assert not source_path.exists()
        assert not legend_path.exists()
        assert not representative_output.exists()
    else:
        np.testing.assert_array_equal(_read_raster(representative_output)[0], expected_representatives)
        np.testing.assert_array_equal(_read_raster(source_path)[0], expected_source_ids)
        assert legend_path.is_file()


@pytest.mark.parametrize(("rule", "expected"), [(params.REP.NEAREST_LOWER, 0.1), (params.REP.NEAREST_UPPER, 0.2)])
def test_explicit_raster_nearest_breaks_rounded_midpoint_ties_and_prefers_exact_value(
    tmp_path: Path, rule: params.REP, expected: float
) -> None:
    inputs = [tmp_path / f"input_{position}.tif" for position in range(3)]
    for path, values in zip(inputs, ([0.1, 0.1], [0.2, 0.2], [NODATA, 0.3]), strict=True):
        _write_raster(path, values, dtype="float64")
    representative_output = tmp_path / "representative.tif"
    compute_stat(
        "median",
        [str(path) for path in inputs],
        str(tmp_path / "median.tif"),
        nodata_policy="exclude",
        selection=params.Policy(params.STAT.MEDIAN, rule, params.RANK.REPRESENTATIVE),
        representative_output_file=str(representative_output),
    )
    np.testing.assert_array_equal(_read_raster(representative_output)[0], [expected, 0.2])
