"""Native raster operations modelled on a supported subset of TUFLOW ASC_to_ASC.

The public functions reproduce a supported subset of ASC_to_ASC operations
without launching ``asc_to_asc.exe``:

* :func:`compute_max` corresponds to ``-max`` but does not create ``_src``.
* :func:`compute_diff` corresponds to ``-dif``/``-diff`` and supports
  ``-change`` and ``-nowetdry`` semantics. ``combine_wd`` is a Python-only
  extension that writes the ``-99``/``+99`` wet/dry classes into the result.
* :func:`compute_stat` supports ``-statMean``, ``-statMedian``, ``-statMin``
  and ``-statMax`` value rasters, source rasters and source legends. The native
  ``median_lower`` statistic selects the lower central contributor.

``-statFrac``, ``-statRank`` and ``-statAll`` are intentionally unsupported.
The configurable NoData policies are project-aware Python behaviour and are
not a claim of exact ASC_to_ASC NoData parity.
"""

from __future__ import annotations

import csv
import time
from collections.abc import Callable, Iterable
from contextlib import ExitStack, closing
from functools import partial
from pathlib import Path
from typing import Any, Literal, Protocol, TypeAlias, cast
from uuid import uuid4

import numpy as np
import numpy.typing as npt
import rasterio
from rasterio.enums import MaskFlags
from rasterio.windows import Window

from .. import ensemble_settings as params
from ..gdal.raster_processing import geotiff_creation_options

NodataPolicy: TypeAlias = Literal["require_all", "zero", "exclude"]
MeanValueMethod: TypeAlias = Literal["closest_source", "arithmetic", "asc_to_asc"]
StatisticType: TypeAlias = Literal["mean", "median", "median_lower", "median_arithmetic", "min", "max"]


class _RasterDataset(Protocol):
    width: int
    height: int
    count: int
    transform: object
    crs: object | None
    nodata: float | int | None
    dtypes: tuple[str, ...]
    meta: dict[str, object]
    mask_flag_enums: list[list[MaskFlags]]

    def block_windows(self, band_index: int) -> Iterable[tuple[tuple[int, int], object]]: ...

    def read(self, band_index: int, *, window: object | None = None) -> npt.NDArray[np.generic]: ...

    def read_masks(self, band_index: int, *, window: object | None = None) -> npt.NDArray[np.uint8]: ...

    def tags(self, band_index: int, *, ns: str) -> dict[str, str]: ...

    def write(self, data: npt.NDArray[np.generic], band_index: int, *, window: object | None = None) -> None: ...

    def update_tags(self, *, ns: str, **tags: str) -> None: ...

    def close(self) -> None: ...


def _open_raster(path: Path, mode: str = "r", profile: dict[str, object] | None = None) -> _RasterDataset:
    if profile is None:
        return cast(
            "_RasterDataset",
            rasterio.open(path, mode),
        )
    return cast(
        "_RasterDataset",
        rasterio.open(
            path,
            mode,
            **cast("dict[str, Any]", profile),
        ),
    )


def _parse_creation_options(extra_args: list[str] | None) -> dict[str, object]:
    """Translate repeated ``-co NAME=VALUE`` arguments into Rasterio profile entries."""
    if not extra_args:
        return {}
    if len(extra_args) % 2:
        msg = "Creation options must use repeated '-co NAME=VALUE' pairs"
        raise ValueError(msg)

    options: dict[str, object] = {}
    for flag, expression in zip(extra_args[::2], extra_args[1::2], strict=True):
        if flag.lower() != "-co" or "=" not in expression:
            msg = f"Invalid creation option: {flag} {expression}"
            raise ValueError(msg)
        key, value = expression.split("=", maxsplit=1)
        if not key or not value:
            msg = f"Invalid creation option: {expression}"
            raise ValueError(msg)
        options[key.lower()] = value
    return options


def _temporary_output(output_path: Path) -> Path:
    return output_path.with_name(f".{output_path.stem}.{uuid4().hex}.tmp{output_path.suffix}")


def _valid_mask(data: npt.NDArray[np.float64], nodata: float | int | None) -> npt.NDArray[np.bool_]:
    valid = np.isfinite(data)
    if nodata is not None and np.isfinite(nodata):
        valid &= data != float(nodata)
    return valid


def _validate_inputs(datasets: list[_RasterDataset], paths: list[Path]) -> None:
    if not datasets:
        msg = "At least one input raster is required"
        raise ValueError(msg)
    reference: _RasterDataset = datasets[0]
    if reference.count < 1:
        msg = f"Input raster has no bands: {paths[0]}"
        raise ValueError(msg)

    for path, dataset in zip(paths[1:], datasets[1:], strict=True):
        if dataset.count < 1:
            msg = f"Input raster has no bands: {path}"
            raise ValueError(msg)
        if (dataset.width, dataset.height) != (reference.width, reference.height):
            msg = f"Raster dimensions do not match the first input: {path}"
            raise ValueError(msg)
        if dataset.transform != reference.transform:
            msg = f"Raster transform does not match the first input: {path}"
            raise ValueError(msg)
        if dataset.crs != reference.crs:
            msg = f"Raster CRS does not match the first input: {path}"
            raise ValueError(msg)


def _creation_option_arguments(options: list[str]) -> list[str]:
    """Convert GDAL ``NAME=VALUE`` options to repeated ``-co`` arguments."""
    return [item for option in options for item in ("-co", option)]


def _tuflow_creation_profile(reference: _RasterDataset) -> dict[str, object]:
    """Apply lossless GeoTIFF creation options explicitly: dataset.meta omits compression."""
    profile: dict[str, object] = reference.meta.copy()
    if str(profile.get("driver", "")).casefold() == "gtiff":
        profile.update(
            _parse_creation_options(
                _creation_option_arguments(geotiff_creation_options(profile="tuflow", threads="ALL_CPUS"))
            )
        )
    return profile


def _source_index_dtype(maximum_source_id: int) -> str:
    """Use the smallest unsigned GeoTIFF type that represents every 1-based source ID."""
    if maximum_source_id <= 255:
        return "uint8"
    if maximum_source_id <= 65535:
        return "uint16"
    return "uint32"


def _output_profile(reference: _RasterDataset, extra_args: list[str] | None) -> tuple[dict[str, object], float]:
    profile = _tuflow_creation_profile(reference)
    profile.update(_parse_creation_options(extra_args))
    profile["count"] = 1
    value_dtype = np.float64 if reference.dtypes[0].lower() == "float64" else np.float32
    profile["dtype"] = np.dtype(value_dtype).name
    source_nodata: float | int | None = reference.nodata
    output_nodata = (
        float(value_dtype(source_nodata)) if source_nodata is not None and np.isfinite(source_nodata) else -9999.0
    )
    profile["nodata"] = output_nodata
    return profile, output_nodata


def _open_inputs(stack: ExitStack, input_files: list[str]) -> tuple[list[Path], list[_RasterDataset]]:
    paths: list[Path] = [Path(value).absolute() for value in input_files]
    if not paths:
        msg = "At least one input raster is required"
        raise ValueError(msg)
    missing: list[Path] = [path for path in paths if not path.is_file()]
    if missing:
        msg = f"Input raster does not exist: {missing[0]}"
        raise FileNotFoundError(msg)
    datasets = [stack.enter_context(closing(_open_raster(path))) for path in paths]
    _validate_inputs(datasets, paths)
    return paths, datasets


def _replace_output(temporary_path: Path, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    # On Windows, background indexers or antivirus may briefly lock a recently closed file.
    for attempt in range(5):
        try:
            temporary_path.replace(output_path)
            return
        except PermissionError:
            if attempt < 4:
                time.sleep(0.5)
            else:
                raise


_RASTER_SIDECAR_SUFFIXES = (".msk", ".msk.aux.xml", ".aux.xml", ".ovr")


def _check_raster_output_paths(output_path: Path) -> None:
    if output_path.is_dir() and not output_path.is_symlink():
        msg = f"Raster output path is a directory: {output_path}"
        raise IsADirectoryError(msg)
    for suffix in _RASTER_SIDECAR_SUFFIXES:
        sidecar = output_path.with_name(output_path.name + suffix)
        if sidecar.is_dir() and not sidecar.is_symlink():
            msg = f"Raster sidecar path is a directory: {sidecar}"
            raise IsADirectoryError(msg)


def _replace_raster_output(temporary_path: Path, output_path: Path) -> None:
    _check_raster_output_paths(output_path)
    backups: list[Path] = []
    with ExitStack() as rollback:
        for suffix in _RASTER_SIDECAR_SUFFIXES:
            temporary_sidecar = temporary_path.with_name(temporary_path.name + suffix)
            output_sidecar = output_path.with_name(output_path.name + suffix)
            if output_sidecar.exists() or output_sidecar.is_symlink():
                # A previous mask, PAM override or overview describes the superseded pixels.
                backup = temporary_sidecar.with_name(temporary_sidecar.name + ".old")
                _replace_output(output_sidecar, backup)
                rollback.callback(_replace_output, backup, output_sidecar)
                backups.append(backup)
            if temporary_sidecar.exists():
                _replace_output(temporary_sidecar, output_sidecar)
                rollback.callback(_replace_output, output_sidecar, temporary_sidecar)
        _replace_output(temporary_path, output_path)
        rollback.pop_all()
    for backup in backups:
        backup.unlink()


def _cleanup_temporary_raster(path: Path) -> None:
    path.unlink(missing_ok=True)
    for suffix in _RASTER_SIDECAR_SUFFIXES:
        path.with_name(path.name + suffix).unlink(missing_ok=True)


def _source_output_paths(
    output_path: Path,
    source_output_file: str | None,
    source_legend_file: str | None,
) -> tuple[Path, Path]:
    """Return explicit or collision-safe default paths for source outputs."""
    source_path = (
        Path(source_output_file).absolute()
        if source_output_file is not None
        else output_path.with_name(f"{output_path.stem}_src{output_path.suffix}")
    )
    legend_path = (
        Path(source_legend_file).absolute()
        if source_legend_file is not None
        else output_path.with_name(f"{output_path.stem}_src_legend.csv")
    )
    if source_path == output_path or (
        source_path.exists() and output_path.exists() and source_path.samefile(output_path)
    ):
        msg = "Source raster path must differ from the value raster path"
        raise ValueError(msg)
    return source_path, legend_path


def source_output_paths(
    output_file: str,
    source_output_file: str | None = None,
    source_legend_file: str | None = None,
) -> tuple[Path, Path]:
    """Return the source raster and legend paths for a value raster."""
    return _source_output_paths(Path(output_file).absolute(), source_output_file, source_legend_file)


def _write_source_legend(legend_path: Path, input_paths: list[Path], source_counts: npt.NDArray[np.int64]) -> None:
    """Atomically write source IDs, original paths, and selected cell counts."""
    if source_counts.shape != (len(input_paths) + 1,):
        msg = "Source counts must contain one bin per input plus NoData source ID 0"
        raise ValueError(msg)
    temporary_path = _temporary_output(legend_path)
    try:
        temporary_path.parent.mkdir(parents=True, exist_ok=True)
        with temporary_path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(["source_id", "source_file", "cell_count"])
            writer.writerows(
                (source_id, str(path), int(source_counts[source_id]))
                for source_id, path in enumerate(input_paths, start=1)
            )
        _replace_output(temporary_path, legend_path)
    finally:
        temporary_path.unlink(missing_ok=True)


def flatten_nested_source_provenance(
    *,
    output_file: str,
    nested_source_files: list[str],
    original_input_groups: list[list[str]],
    source_output_file: str | None = None,
    source_legend_file: str | None = None,
) -> None:
    """Replace an intermediate source mapping with original-input source IDs.

    ``compute_stat`` initially records which intermediate input supplied each
    output cell. Each intermediate input has its own source raster whose local
    IDs identify the original rasters in the corresponding input group. This
    function composes those two mappings into one 1-based source raster and a
    legend that points directly to the original rasters.
    """
    if not nested_source_files:
        msg = "At least one nested source raster is required"
        raise ValueError(msg)
    if len(nested_source_files) != len(original_input_groups):
        msg = "Nested source rasters and original input groups must have equal lengths"
        raise ValueError(msg)
    if any(not group for group in original_input_groups):
        msg = "Every nested source raster must have at least one original input"
        raise ValueError(msg)

    source_path, legend_path = source_output_paths(output_file, source_output_file, source_legend_file)
    temporary_source_path: Path = _temporary_output(source_path)
    original_paths: list[Path] = [Path(value).absolute() for group in original_input_groups for value in group]
    missing_originals: list[Path] = [path for path in original_paths if not path.is_file()]
    if missing_originals:
        msg = f"Original source raster does not exist: {missing_originals[0]}"
        raise FileNotFoundError(msg)
    if len(original_paths) > np.iinfo(np.int32).max:
        msg = "Too many original rasters for a 32-bit source-ID raster"
        raise ValueError(msg)

    source_counts = np.zeros(len(original_paths) + 1, dtype=np.int64)
    try:
        with ExitStack() as stack:
            stack.enter_context(rasterio.Env(GDAL_CACHEMAX=512, VSI_CACHE=True))
            _, datasets = _open_inputs(stack, [str(source_path), *nested_source_files])
            selector, *nested_sources = datasets
            # Flattening creates a fresh TIFF: selector.meta does not retain
            # its DEFLATE compression settings, so reapply the shared profile.
            profile = _tuflow_creation_profile(selector)
            profile["count"] = 1
            profile["dtype"] = _source_index_dtype(len(original_paths))
            profile["nodata"] = 0
            destination = stack.enter_context(closing(_open_raster(temporary_source_path, "w", profile)))

            group_offsets: list[int] = []
            running_offset = 0
            for group in original_input_groups:
                group_offsets.append(running_offset)
                running_offset += len(group)

            for _, window in _chunk_windows(selector, num_datasets=len(datasets)):
                selected_groups = np.asarray(selector.read(1, window=window), dtype=np.int64)
                flattened_ids = np.zeros(selected_groups.shape, dtype=np.int32)
                for group_index, (nested_source, originals, offset) in enumerate(
                    zip(nested_sources, original_input_groups, group_offsets, strict=True),
                    start=1,
                ):
                    group_cells = selected_groups == group_index
                    if not np.any(group_cells):
                        continue
                    local_ids = np.asarray(nested_source.read(1, window=window), dtype=np.int64)
                    valid_local_ids = (local_ids >= 1) & (local_ids <= len(originals))
                    selected_cells = group_cells & valid_local_ids
                    flattened_ids[selected_cells] = np.asarray(offset + local_ids[selected_cells], dtype=np.int32)
                destination.write(flattened_ids, 1, window=window)
                source_counts += np.bincount(flattened_ids.ravel(), minlength=source_counts.size)

        _replace_raster_output(temporary_source_path, source_path)
        _write_source_legend(legend_path, original_paths, source_counts)
    finally:
        _cleanup_temporary_raster(temporary_source_path)


def _chunk_windows(
    dataset: _RasterDataset, num_datasets: int = 1, memory_limit_mb: int = 2048
) -> Iterable[tuple[tuple[int, int], Window]]:
    """Yield rectangular windows of rows to optimize I/O, safely bounded by a memory limit.

    The peak memory for a statistical operation on N aligned chunks of float64 data is
    conservatively around 200 bytes per pixel per dataset (factoring in float64 arrays,
    valid masks, np.stack allocations, and output arrays).
    """
    bytes_per_pixel_per_dataset = 200
    max_pixels: int = (memory_limit_mb * 1024 * 1024) // (bytes_per_pixel_per_dataset * num_datasets)

    height: int = dataset.height
    width: int = dataset.width
    # Ensure we always read at least 1 row, even if memory limit is tiny
    chunk_rows: int = max(1, max_pixels // width)

    for row_off in range(0, height, chunk_rows):
        row_count: int = min(chunk_rows, height - row_off)
        # Yield a dummy index (0, row_off) to match the signature of block_windows
        yield ((0, row_off), Window(0, row_off, width, row_count))


def _needs_independent_mask(dataset: _RasterDataset) -> bool:
    """Skip mask reads only when numeric validation covers the first band."""
    return set(dataset.mask_flag_enums[0]) not in ({MaskFlags.all_valid}, {MaskFlags.nodata})


def _open_value_output(
    stack: ExitStack, path: Path, profile: dict[str, object], nodata: float
) -> tuple[_RasterDataset, np.dtype[np.floating[Any]], float]:
    destination = stack.enter_context(closing(_open_raster(path, "w+", profile)))
    dtype = np.dtype(destination.dtypes[0])
    # Older GDAL exposes half-precision GeoTIFF bands as Float32 with an NBITS band tag.
    if dtype == np.dtype(np.float32) and destination.tags(1, ns="IMAGE_STRUCTURE").get("NBITS") == "16":
        dtype = np.dtype(np.float16)
    if dtype == np.dtype(np.float16):
        with np.errstate(over="ignore"):
            representable = float(np.float16(nodata)) == nodata
        if not representable:
            nodata = np.nan
            destination.nodata = nodata
    return destination, dtype, nodata


def _collides_with_nodata(stored: npt.NDArray[np.floating[Any]], valid: npt.NDArray[np.bool_], nodata: float) -> bool:
    matches = stored == nodata
    if nodata != 0:
        # GDAL's generated NoData mask uses single-precision epsilon for both float types.
        comparisons = stored.astype(np.float32) if stored.dtype == np.dtype(np.float16) else stored
        tolerance = 2.0 * float(np.finfo(np.float32).eps)
        with np.errstate(over="ignore", invalid="ignore"):
            matches |= np.abs(comparisons - nodata) < tolerance * np.abs(comparisons + nodata)
    return bool((valid & matches).any())


def _write_value_window(
    destination: _RasterDataset,
    dtype: np.dtype[np.floating[Any]],
    window: Window,
    values: npt.NDArray[np.float64],
    valid: npt.NDArray[np.bool_],
    nodata: float,
    windows: Callable[[], Iterable[tuple[tuple[int, int], Window]]],
) -> float:
    """Preserve the legacy sentinel unless it collides in the stored dtype."""
    stored = values.astype(dtype)
    if np.isfinite(nodata) and _collides_with_nodata(stored, valid, nodata):
        # Earlier windows had no collisions, so their sentinel pixels are
        # exactly the invalid cells. Only revisit them when changing encoding.
        for _, previous_window in windows():
            if previous_window == window:
                break
            previous = destination.read(1, window=previous_window)
            previous[previous == nodata] = np.nan
            destination.write(previous, 1, window=previous_window)
        nodata = np.nan
        destination.nodata = nodata
    stored[~valid] = nodata
    destination.write(stored, 1, window=window)
    return nodata


def compute_max(input_files: list[str], output_file: str, extra_args: list[str] | None = None) -> None:
    """Write the maximum of valid contributors, or NoData where all are unavailable."""
    output_path: Path = Path(output_file).absolute()
    temporary_path: Path = _temporary_output(output_path)
    try:
        with ExitStack() as stack:
            stack.enter_context(rasterio.Env(GDAL_CACHEMAX=512, VSI_CACHE=True))
            _, datasets = _open_inputs(stack, input_files)
            mask_reads = [_needs_independent_mask(dataset) for dataset in datasets]
            profile, output_nodata = _output_profile(datasets[0], extra_args)
            destination, dtype, output_nodata = _open_value_output(stack, temporary_path, profile, output_nodata)
            windows = partial(_chunk_windows, datasets[0], num_datasets=len(datasets))
            for _, window in windows():
                maximum = None
                any_valid = None
                for dataset, independent_mask in zip(datasets, mask_reads, strict=True):
                    data = np.asarray(dataset.read(1, window=window), dtype=np.float64)
                    valid = _valid_mask(data, dataset.nodata)
                    if independent_mask:
                        valid &= dataset.read_masks(1, window=window) != 0
                    values = np.where(valid, data, -np.inf)
                    maximum = values if maximum is None else np.maximum(maximum, values)
                    any_valid = valid if any_valid is None else any_valid | valid
                if maximum is None or any_valid is None:
                    msg = "No raster values were read"
                    raise RuntimeError(msg)
                output_nodata = _write_value_window(
                    destination, dtype, window, maximum, any_valid, output_nodata, windows
                )
        _replace_raster_output(temporary_path, output_path)
    finally:
        _cleanup_temporary_raster(temporary_path)


def compute_diff(
    file1: str,
    file2: str,
    output_file: str,
    change: bool = False,
    nowetdry: bool = False,
    combine_wd: bool = False,
    extra_args: list[str] | None = None,
) -> None:
    """Write ``file1 - file2`` using ASC_to_ASC difference conventions.

    By default the numeric difference is written only where both inputs are
    valid and a separate ``_wd`` raster identifies wet-to-dry as ``-99`` and
    dry-to-wet as ``+99``. ``change`` treats NoData as zero. ``nowetdry``
    suppresses the separate classification raster. ``combine_wd`` is a
    Python-only extension that places the classifications in the main output.
    Independent masks mark unknown coverage in either input. Such cells remain
    NoData in both outputs, including when numeric NoData is treated as zero.
    """
    output_path: Path = Path(output_file).absolute()
    wet_dry_path: Path = output_path.with_name(f"{output_path.stem}_wd{output_path.suffix}")
    temporary_output: Path = _temporary_output(output_path)
    temporary_wet_dry: Path = _temporary_output(wet_dry_path)
    try:
        with ExitStack() as stack:
            stack.enter_context(cm=rasterio.Env(GDAL_CACHEMAX=512, VSI_CACHE=True))
            _, datasets = _open_inputs(stack, [file1, file2])
            first, second = datasets
            # A mask derived solely from numeric NoData must retain the dry-cell conventions.
            masked_sources = [dataset for dataset in datasets if _needs_independent_mask(dataset)]
            profile, output_nodata = _output_profile(first, extra_args)
            destination, dtype, output_nodata = _open_value_output(stack, temporary_output, profile, output_nodata)
            wet_dry_destination: _RasterDataset | None = None
            wet_dry_dtype, wet_dry_nodata = dtype, output_nodata
            if not change and not nowetdry and not combine_wd:
                wet_dry_destination, wet_dry_dtype, wet_dry_nodata = _open_value_output(
                    stack, temporary_wet_dry, profile, wet_dry_nodata
                )

            windows = partial(_chunk_windows, first, num_datasets=len(datasets))
            for _, window in windows():
                first_data = np.asarray(first.read(1, window=window), dtype=np.float64)
                second_data = np.asarray(second.read(1, window=window), dtype=np.float64)
                first_valid = _valid_mask(first_data, first.nodata)
                second_valid = _valid_mask(second_data, second.nodata)

                if change:
                    difference = np.where(first_valid, first_data, 0.0) - np.where(second_valid, second_data, 0.0)
                    difference_valid = first_valid | second_valid
                else:
                    difference_valid = first_valid & second_valid
                    difference = np.zeros(first_data.shape, dtype=np.float64)
                    np.subtract(first_data, second_data, out=difference, where=difference_valid)

                transition_valid = first_valid ^ second_valid
                if not change and not nowetdry and combine_wd:
                    difference[transition_valid] = np.where(first_valid[transition_valid], 99.0, -99.0)
                    difference_valid |= transition_valid

                for source in masked_sources:
                    known = source.read_masks(1, window=window) != 0
                    difference_valid &= known
                    transition_valid &= known

                output_nodata = _write_value_window(
                    destination, dtype, window, difference, difference_valid, output_nodata, windows
                )
                if wet_dry_destination is not None:
                    wet_dry = np.where(first_valid, 99.0, -99.0)
                    wet_dry_nodata = _write_value_window(
                        wet_dry_destination, wet_dry_dtype, window, wet_dry, transition_valid, wet_dry_nodata, windows
                    )

        if not change and not nowetdry and not combine_wd:
            _check_raster_output_paths(wet_dry_path)
        _replace_raster_output(temporary_output, output_path)
        if not change and not nowetdry and not combine_wd:
            _replace_raster_output(temporary_wet_dry, wet_dry_path)
    finally:
        _cleanup_temporary_raster(temporary_output)
        _cleanup_temporary_raster(temporary_wet_dry)


def _midpoint(lower: npt.NDArray[np.float64], upper: npt.NDArray[np.float64]) -> npt.NDArray[np.float64]:
    # Preserve tiny values by adding first when the sum is representable.
    with np.errstate(over="ignore", invalid="ignore"):
        pair_sum = lower + upper
        return np.where(np.isinf(pair_sum), lower * 0.5 + upper * 0.5, pair_sum * 0.5)


def _pick_representative(
    data: npt.NDArray[np.float64],
    eligible: npt.NDArray[np.bool_],
    statistic: npt.NDArray[np.float64],
    rule: params.REP,
    *,
    explicit: bool,
) -> npt.NDArray[np.intp]:
    """Return first input positions for the selected value at each cell."""
    if rule is params.REP.AT_OR_ABOVE:
        return np.argmin(np.where(eligible & (data >= statistic), data, np.inf), axis=0)
    if rule is params.REP.AT_OR_BELOW:
        return np.argmax(np.where(eligible & (data <= statistic), data, -np.inf), axis=0)
    if explicit:
        below = np.argmax(np.where(eligible & (data <= statistic), data, -np.inf), axis=0)
        above = np.argmin(np.where(eligible & (data >= statistic), data, np.inf), axis=0)
        # An exact observation is both brackets. Otherwise test the same
        # midpoint used by median to avoid subtracting already-rounded values.
        midpoint = _midpoint(_take_window(data, below), _take_window(data, above))
        choose_above = statistic >= midpoint if rule is params.REP.NEAREST_UPPER else statistic > midpoint
        return np.where(choose_above, above, below)

    distances = np.where(eligible, np.abs(data - statistic), np.inf)
    closest = eligible & (distances == np.min(distances, axis=0))
    return np.argmax(np.where(closest, data, -np.inf), axis=0)


def _mean_window(
    data: npt.NDArray[np.float64],
    eligible: npt.NDArray[np.bool_],
    valid: npt.NDArray[np.bool_],
    count: npt.NDArray[np.intp],
    *,
    explicit: bool,
) -> npt.NDArray[np.float64]:
    contributors = np.where(eligible, data, 0.0)
    with np.errstate(over="ignore", invalid="ignore"):
        total = np.sum(contributors, axis=0, dtype=np.float64)
    mean = np.zeros(total.shape, dtype=np.float64)
    np.divide(total, count, out=mean, where=valid)
    if not explicit:
        return mean
    overflow = valid & ~np.isfinite(mean)
    if np.any(overflow):
        # Rescale only cells whose finite contributors overflowed the sum.
        scaled = contributors[:, overflow]
        scale = np.max(np.abs(scaled), axis=0)
        mean[overflow] = (np.sum(scaled / scale, axis=0) / count[overflow]) * scale
    # Roundoff can put the mean one ulp outside a constant population.
    minimum = np.min(data, axis=0, where=eligible, initial=np.inf)
    maximum = np.max(data, axis=0, where=eligible, initial=-np.inf)
    return np.clip(mean, minimum, maximum)


def _take_window(data: npt.NDArray[np.float64], indexes: npt.NDArray[np.intp]) -> npt.NDArray[np.float64]:
    return np.take_along_axis(data, indexes[np.newaxis, ...], axis=0)[0]


def _ensemble_window(
    data: npt.NDArray[np.float64],
    eligible: npt.NDArray[np.bool_],
    valid: npt.NDArray[np.bool_],
    count: npt.NDArray[np.intp],
    statistic: params.STAT,
    representative: params.REP,
    *,
    explicit: bool,
) -> tuple[npt.NDArray[np.float64], npt.NDArray[np.intp] | None]:
    """Compute a statistic and independently choose a contributor when requested."""
    middle_rule = representative in {params.REP.LOWER_MIDDLE, params.REP.UPPER_MIDDLE}
    if statistic is params.STAT.MEAN and not middle_rule:
        values = _mean_window(data, eligible, valid, count, explicit=explicit)
        indexes = (
            None
            if representative is params.REP.NONE
            else _pick_representative(data, eligible, values, representative, explicit=explicit)
        )
        return values, indexes

    sorted_indexes = np.argsort(np.where(eligible, data, np.inf), axis=0, kind="stable")
    # Clamping keeps empty cells indexable. Their output remains masked.
    lower_rank = np.maximum(count - 1, 0) // 2
    upper_rank = count // 2
    lower = np.take_along_axis(sorted_indexes, lower_rank[np.newaxis, ...], axis=0)[0]
    upper = np.take_along_axis(sorted_indexes, upper_rank[np.newaxis, ...], axis=0)[0]

    if statistic is params.STAT.MEAN:
        values = _mean_window(data, eligible, valid, count, explicit=explicit)
    elif statistic is params.STAT.MEDIAN_LOWER:
        values = _take_window(data, lower)
    elif statistic is params.STAT.MEDIAN_UPPER:
        values = _take_window(data, upper)
    else:
        values = _midpoint(_take_window(data, lower), _take_window(data, upper))

    if representative is params.REP.NONE:
        return values, None
    if representative is params.REP.LOWER_MIDDLE:
        return values, lower
    if representative is params.REP.UPPER_MIDDLE:
        return values, upper
    return values, _pick_representative(data, eligible, values, representative, explicit=explicit)


def _write_statistic_tags(
    destination: _RasterDataset,
    profile: dict[str, object],
    *,
    statistic: str,
    nodata_policy: NodataPolicy,
    mean_value_method: MeanValueMethod,
    write_source: bool,
    selection: params.Policy | None,
    raster_value: str,
) -> None:
    """Embed provenance only in TIFF profiles that store GDAL metadata internally."""
    if (
        str(profile.get("driver", "")).casefold() != "gtiff"
        or str(profile.get("profile", "GDALGeoTIFF")).casefold() != "gdalgeotiff"
    ):
        # Sidecars would have temporary names and are outside the output contract.
        return

    if selection is not None:
        destination.update_tags(
            ns="ryan_tools",
            statistic=selection.statistic.value,
            representative=selection.representative.value,
            critical_ranking=selection.critical_ranking.value,
            raster_value=raster_value,
            nodata_policy=nodata_policy,
        )
        return
    if statistic not in {"mean", "median", "median_lower", "median_arithmetic"}:
        return
    if statistic == "median_arithmetic":
        statistic_name = "arithmetic_median"
        value_method = "central_value_average"
        source_selection = "upper_middle_rank"
        ties = "stable_input_order_at_selected_rank"
    elif statistic in {"median", "median_lower"}:
        rank = "lower" if statistic == "median_lower" else "upper"
        statistic_name = f"{rank}_median"
        value_method = f"{rank}_middle_value"
        source_selection = f"{rank}_middle_rank"
        ties = "stable_input_order_at_selected_rank"
    else:
        statistic_name = "arithmetic_mean"
        value_method = "nearest_contributing_value" if mean_value_method == "closest_source" else "arithmetic_mean"
        if mean_value_method == "asc_to_asc":
            source_selection = "lowest_value_at_or_above_mean"
            ties = "first_input_with_selected_value"
        else:
            source_selection = "nearest_to_mean"
            ties = "higher_value_then_first_input"

    destination.update_tags(
        ns="ryan_tools",
        statistic=statistic_name,
        value_method=value_method,
        source_selection=source_selection if write_source else "none",
        ties=ties,
        nodata_policy=nodata_policy,
    )


def compute_stat(
    stat_type: str,
    input_files: list[str],
    output_file: str,
    extra_args: list[str] | None = None,
    nodata_policy: NodataPolicy = "require_all",
    mean_value_method: MeanValueMethod = "closest_source",
    write_source: bool = False,
    source_output_file: str | None = None,
    source_legend_file: str | None = None,
    *,
    selection: params.Policy | None = None,
    representative_output_file: str | None = None,
) -> None:
    """Write a supported cell-wise ASC_to_ASC-style statistic.

    ``require_all`` writes NoData unless every input is valid. ``zero`` includes
    invalid inputs as zeroes where at least one input is valid, preserving
    NoData where all inputs are invalid (outside the model extent).
    ``exclude`` calculates from valid inputs and writes NoData where none
    are valid.

    Median uses ASC_to_ASC's upper-median convention: for an even number of
    contributing values, index ``n // 2`` in ascending order is returned.
    Choose ``median_lower`` for index ``(n - 1) // 2``. Both use the same
    central contributor for an odd count.

    For mean, the default ``closest_source`` method first calculates the
    arithmetic mean under the selected NoData policy, then returns the nearest
    policy-adjusted contributing value. Equal-distance ties select the higher
    value. Choose ``arithmetic`` to write the numeric mean itself while using
    the same closest-source rule, or ``asc_to_asc`` to write the numeric mean
    while selecting the lowest contributing source value at or above it, as
    ASC_to_ASC does. Under the ``zero`` policy, substituted NoData zeroes are
    eligible source values.

    With ``write_source=True``, a 1-based source-ID raster named
    ``<output_stem>_src`` and a ``<output_stem>_src_legend.csv`` mapping are
    written beside the value raster. IDs follow the caller-provided input
    order. Mean source selection uses the first matching input for equal
    values. Median source selection uses a stable sort, so the selected
    rank within equal values follows input order. A source cell is zero
    (the source raster's NoData) wherever the value output is NoData. Source
    output is disabled by default.

    Mean and median value rasters using the GDALGeoTIFF profile embed the
    statistic, value method, source selection, tie rule and NoData policy in
    the ``ryan_tools`` metadata domain. Other formats receive no metadata sidecar
    from this operation.

    An explicit ensemble selection writes the calculated statistic while source
    IDs identify the chosen representative. It can also write the selected
    values to a companion raster for representative-based duration ranking.
    The `none` representative disables source output. For a min/max operation,
    selection supplies output metadata and the operation still computes the
    min/max over the raster inputs.

    Mean, arithmetic median, both median ranks, minimum and maximum are supported.
    """
    normalized_stat: str = stat_type.lower().removeprefix("-stat")
    if normalized_stat not in {"mean", "median", "median_lower", "median_arithmetic", "min", "max"}:
        msg = f"Unsupported stat_type: {stat_type}"
        raise ValueError(msg)
    if nodata_policy not in {"require_all", "zero", "exclude"}:
        msg = f"Unsupported nodata_policy: {nodata_policy}"
        raise ValueError(msg)
    if mean_value_method not in {"closest_source", "arithmetic", "asc_to_asc"}:
        msg = f"Unsupported mean_value_method: {mean_value_method}"
        raise ValueError(msg)
    is_extremum = normalized_stat in {"min", "max"}
    if selection is not None and selection.representative is params.REP.NONE:
        if selection.critical_ranking is params.RANK.REPRESENTATIVE:
            msg = "Representative ranking requires a representative rule"
            raise ValueError(msg)
        write_source = False
    if representative_output_file is not None and (
        selection is None or selection.representative is params.REP.NONE or is_extremum
    ):
        msg = "A representative value raster requires an ensemble statistic and a representative rule"
        raise ValueError(msg)
    if not write_source and (source_output_file is not None or source_legend_file is not None):
        msg = "Source output paths cannot be supplied when write_source is False"
        raise ValueError(msg)

    output_path: Path = Path(output_file).absolute()
    temporary_path: Path = _temporary_output(output_path)
    source_path, legend_path = _source_output_paths(output_path, source_output_file, source_legend_file)
    temporary_source_path: Path = _temporary_output(source_path)
    representative_path = Path(representative_output_file).absolute() if representative_output_file else None
    temporary_representative_path = _temporary_output(representative_path) if representative_path is not None else None
    if representative_path is not None:
        other_paths = [output_path, source_path, legend_path, *(Path(item).absolute() for item in input_files)]
        if any(
            representative_path == other
            or (representative_path.exists() and other.exists() and representative_path.samefile(other))
            for other in other_paths
        ):
            msg = "Representative raster path must differ from all input and output paths"
            raise ValueError(msg)
        _check_raster_output_paths(representative_path)
    input_paths: list[Path] = []
    try:
        with ExitStack() as stack:
            stack.enter_context(rasterio.Env(GDAL_CACHEMAX=512, VSI_CACHE=True))
            input_paths, datasets = _open_inputs(stack, input_files)
            if len(datasets) > np.iinfo(np.int32).max:
                msg = "Too many input rasters for a 32-bit source-ID raster"
                raise ValueError(msg)
            profile, output_nodata = _output_profile(datasets[0], extra_args)
            destination, dtype, output_nodata = _open_value_output(stack, temporary_path, profile, output_nodata)
            _write_statistic_tags(
                destination,
                profile,
                statistic=normalized_stat,
                nodata_policy=nodata_policy,
                mean_value_method=mean_value_method,
                write_source=write_source,
                selection=selection,
                raster_value=f"critical_{selection.critical_ranking}" if is_extremum and selection else "statistic",
            )
            representative_destination = None
            representative_dtype = dtype
            representative_nodata = output_nodata
            if temporary_representative_path is not None:
                representative_destination, representative_dtype, representative_nodata = _open_value_output(
                    stack, temporary_representative_path, profile, output_nodata
                )
                _write_statistic_tags(
                    representative_destination,
                    profile,
                    statistic=normalized_stat,
                    nodata_policy=nodata_policy,
                    mean_value_method=mean_value_method,
                    write_source=write_source,
                    selection=selection,
                    raster_value="representative",
                )
            source_destination: _RasterDataset | None = None
            source_counts: npt.NDArray[np.int64] = np.zeros(len(datasets) + 1, dtype=np.int64)
            if write_source:
                source_profile = profile.copy()
                source_profile["dtype"] = _source_index_dtype(len(datasets))
                source_profile["nodata"] = 0
                source_destination = stack.enter_context(
                    closing(_open_raster(temporary_source_path, "w", source_profile))
                )
            windows = partial(_chunk_windows, datasets[0], num_datasets=len(datasets))
            for _, window in windows():
                arrays = [np.asarray(dataset.read(1, window=window), dtype=np.float64) for dataset in datasets]
                valid_arrays = [
                    _valid_mask(data, dataset.nodata) & (dataset.read_masks(1, window=window) != 0)
                    for data, dataset in zip(arrays, datasets, strict=True)
                ]
                stack_data = np.stack(arrays, axis=0)
                stack_valid = np.stack(valid_arrays, axis=0)
                if nodata_policy == "require_all":
                    adjusted_data = stack_data
                    eligible = stack_valid
                    output_valid = np.all(stack_valid, axis=0)
                    valid_count = np.full(stack_data.shape[1:], stack_data.shape[0], dtype=np.intp)
                elif nodata_policy == "zero":
                    adjusted_data = np.where(stack_valid, stack_data, 0.0)
                    eligible = np.ones(stack_valid.shape, dtype=np.bool_)
                    output_valid = np.any(stack_valid, axis=0)
                    valid_count = np.full(stack_data.shape[1:], stack_data.shape[0], dtype=np.intp)
                else:
                    adjusted_data = stack_data
                    eligible = stack_valid
                    valid_count = np.asarray(np.sum(stack_valid, axis=0, dtype=np.intp))
                    output_valid = valid_count > 0
                output_valid = np.asarray(output_valid, dtype=np.bool_)

                if is_extremum:
                    if normalized_stat == "max":
                        selectable = np.where(eligible, adjusted_data, -np.inf)
                        source_indexes = np.argmax(selectable, axis=0)
                    else:
                        selectable = np.where(eligible, adjusted_data, np.inf)
                        source_indexes = np.argmin(selectable, axis=0)
                    statistic = np.take_along_axis(selectable, source_indexes[np.newaxis, ...], axis=0)[0]
                    if nodata_policy == "zero":
                        # An invalid contributing cell can represent zero in the
                        # statistic, but if a real zero ties it, attribute the
                        # source to the valid raster. Otherwise an all-NoData
                        # duration could win a max tie and lose provenance.
                        valid_ties = stack_valid & (selectable == statistic)
                        preferred = np.argmax(valid_ties, axis=0)
                        source_indexes = np.where(np.any(valid_ties, axis=0), preferred, source_indexes)
                else:
                    if selection is not None:
                        statistic_method = selection.statistic
                        representative_method = selection.representative
                    elif normalized_stat == "mean":
                        statistic_method = params.STAT.MEAN
                        representative_method = (
                            params.REP.AT_OR_ABOVE if mean_value_method == "asc_to_asc" else params.REP.NEAREST_UPPER
                        )
                    elif normalized_stat == "median_arithmetic":
                        statistic_method = params.STAT.MEDIAN
                        representative_method = params.REP.UPPER_MIDDLE
                    elif normalized_stat == "median_lower":
                        statistic_method = params.STAT.MEDIAN_LOWER
                        representative_method = params.REP.LOWER_MIDDLE
                    else:
                        statistic_method = params.STAT.MEDIAN_UPPER
                        representative_method = params.REP.UPPER_MIDDLE

                    use_closest_as_mean = (
                        selection is None and normalized_stat == "mean" and mean_value_method == "closest_source"
                    )
                    statistic, source_indexes = _ensemble_window(
                        adjusted_data,
                        eligible,
                        output_valid,
                        valid_count,
                        statistic_method,
                        representative_method
                        if write_source or representative_destination is not None or use_closest_as_mean
                        else params.REP.NONE,
                        explicit=selection is not None,
                    )
                    if use_closest_as_mean and source_indexes is not None:
                        statistic = _take_window(adjusted_data, source_indexes)

                output_nodata = _write_value_window(
                    destination, dtype, window, statistic, output_valid, output_nodata, windows
                )
                if representative_destination is not None and source_indexes is not None:
                    representative_nodata = _write_value_window(
                        representative_destination,
                        representative_dtype,
                        window,
                        _take_window(adjusted_data, source_indexes),
                        output_valid,
                        representative_nodata,
                        windows,
                    )
                if source_destination is not None and source_indexes is not None:
                    source_ids = np.asarray(np.where(output_valid, source_indexes + 1, 0), dtype=np.int32)
                    source_destination.write(source_ids, 1, window=window)
                    source_counts += np.bincount(source_ids.ravel(), minlength=source_counts.size)
        if write_source:
            _check_raster_output_paths(source_path)
        _replace_raster_output(temporary_path, output_path)
        if representative_path is not None and temporary_representative_path is not None:
            _replace_raster_output(temporary_representative_path, representative_path)
        if write_source:
            _replace_raster_output(temporary_source_path, source_path)
            _write_source_legend(legend_path, input_paths, source_counts)
    finally:
        _cleanup_temporary_raster(temporary_path)
        _cleanup_temporary_raster(temporary_source_path)
        if temporary_representative_path is not None:
            _cleanup_temporary_raster(temporary_representative_path)
