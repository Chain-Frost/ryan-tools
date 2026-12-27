"""Experimental block-streamed stage-storage calculations for a single-band DEM."""

# moved from unsorted, not tested in production yet - 2026-08-20

from __future__ import annotations

from collections.abc import Iterable, Iterator, Sequence
from contextlib import closing
from pathlib import Path
from typing import Protocol, cast

import numpy as np
import numpy.typing as npt
import rasterio
from loguru import logger
from rasterio.enums import MaskFlags

from ..hydrology.units import convert_value
from .physical_band import PhysicalBandMetadata, validate_unscaled_band


class _AffineTransform(Protocol):
    a: float
    b: float
    d: float
    e: float


class _RasterCRS(Protocol):
    is_projected: bool
    linear_units: str
    linear_units_factor: tuple[str, float]

    def to_string(self) -> str: ...


class _RasterDataset(PhysicalBandMetadata, Protocol):
    count: int
    width: int
    height: int
    nodata: float | int | None
    mask_flag_enums: Sequence[Sequence[MaskFlags]]
    transform: _AffineTransform
    crs: _RasterCRS | None

    def block_windows(self, band_index: int) -> Iterable[tuple[tuple[int, int], object]]: ...

    def read(self, band_index: int, *, window: object | None = None) -> npt.NDArray[np.generic]: ...

    def read_masks(self, band_index: int, *, window: object) -> npt.NDArray[np.uint8]: ...

    def close(self) -> None: ...


def _open_raster(path: Path) -> _RasterDataset:
    return cast(
        "_RasterDataset",
        rasterio.open(path),
    )


def _valid_blocks(source: _RasterDataset, nodata_value: float | None) -> Iterator[npt.NDArray[np.float64]]:
    """Yield finite terrain cells, applying independent masks as well as the numeric sentinel."""
    effective_nodata = source.nodata if nodata_value is None else nodata_value
    flags = set(source.mask_flag_enums[0])
    # A mask generated from metadata alone would reapply a sentinel the caller replaced.
    read_mask = MaskFlags.all_valid not in flags and flags != {MaskFlags.nodata}
    for _, window in source.block_windows(1):
        values = np.asarray(source.read(1, window=window), dtype=np.float64)
        valid = np.isfinite(values)
        if effective_nodata is not None and np.isfinite(effective_nodata):
            valid &= values != float(effective_nodata)
        if read_mask:
            valid &= source.read_masks(1, window=window) != 0
        if valid.any():
            yield values[valid]


def _validate_volume_crs(source: _RasterDataset, path: Path) -> None:
    """Require horizontal coordinates measured in metres before calculating m3."""
    crs = source.crs
    if crs is None:
        msg = f"Stage-storage volume in cubic metres requires DEM CRS metadata: {path}"
        raise ValueError(msg)
    if not crs.is_projected:
        msg = f"Stage-storage requires a projected metre-based DEM CRS, received {crs.to_string()}: {path}"
        raise ValueError(msg)
    if crs.linear_units_factor[1] != 1.0:
        msg = (
            f"Stage-storage volume in cubic metres requires metre-based DEM coordinates, "
            f"received {crs.linear_units!r}: {path}"
        )
        raise ValueError(msg)


def find_elevation_bounds(dem_path: Path, nodata_value: float | None = None) -> tuple[float, float]:
    """Return finite bounds in metres from an unpacked DEM using block streaming."""
    if not dem_path.is_file():
        msg = f"DEM does not exist: {dem_path}"
        raise FileNotFoundError(msg)
    minimum = np.inf
    maximum = -np.inf
    with closing(_open_raster(dem_path)) as source:
        if source.count != 1:
            msg = f"Stage-storage requires a single-band DEM: {dem_path}"
            raise ValueError(msg)
        validate_unscaled_band(source, dem_path, unit="m", allow_untagged_units=True)
        for values in _valid_blocks(source, nodata_value):
            minimum = min(minimum, float(values.min()))
            maximum = max(maximum, float(values.max()))
    if not np.isfinite(minimum) or not np.isfinite(maximum):
        msg = f"DEM contains no finite data cells: {dem_path}"
        raise ValueError(msg)
    return float(minimum), float(maximum)


def compute_stage_storage(
    dem_path: Path, levels: Sequence[float], nodata_value: float | None = None, *, level_unit: str = "m"
) -> dict[float, float]:
    """Return cumulative volume (m³), keyed by increasing stages in metres.

    Explicit level_unit declares the input stage scale (default metres).
    Stage values must refer to the DEM vertical datum. The DEM itself must
    contain unpacked metre elevations; untagged bands retain the legacy metre
    assumption. Geographic or non-metre horizontal CRSs are rejected.
    """
    path = dem_path.absolute()
    if not path.is_file():
        msg = f"DEM does not exist: {path}"
        raise FileNotFoundError(msg)
    level_values = np.asarray(list(levels), dtype=np.float64)
    if level_values.ndim != 1 or level_values.size == 0:
        msg = "At least one stage level is required"
        raise ValueError(msg)
    if not np.all(np.isfinite(level_values)):
        msg = "Stage levels must be finite"
        raise ValueError(msg)
    level_values = np.asarray(
        [convert_value(float(level), level_unit, "m") for level in level_values], dtype=np.float64
    )
    if not np.all(np.diff(level_values) > 0):
        msg = "Stage levels must be unique and strictly increasing"
        raise ValueError(msg)

    bin_edges = np.concatenate(([-np.inf], level_values, [np.inf]))
    global_counts = np.zeros(len(bin_edges) - 1, dtype=np.int64)
    global_sums = np.zeros(len(bin_edges) - 1, dtype=np.float64)

    with closing(_open_raster(path)) as source:
        if source.count != 1:
            msg = f"Stage-storage requires a single-band DEM: {path}"
            raise ValueError(msg)
        _validate_volume_crs(source, path)
        validate_unscaled_band(source, path, unit="m", allow_untagged_units=True)
        determinant = source.transform.a * source.transform.e - source.transform.b * source.transform.d
        cell_area = abs(float(determinant))
        if not np.isfinite(cell_area) or cell_area <= 0:
            msg = f"DEM has an invalid cell transform: {path}"
            raise ValueError(msg)
        logger.info(
            "Computing stage-storage for {} ({}x{}) using block streaming.",
            path.name,
            source.width,
            source.height,
        )
        for values in _valid_blocks(source, nodata_value):
            counts, _ = np.histogram(values, bins=bin_edges)
            sums, _ = np.histogram(values, bins=bin_edges, weights=values)
            global_counts += counts
            global_sums += sums

    # Include the overflow bin so that valid, entirely dry terrain still returns zero.
    if not global_counts.any():
        msg = f"DEM contains no finite data cells: {path}"
        raise ValueError(msg)
    cumulative_counts = np.cumsum(global_counts)
    cumulative_sums = np.cumsum(global_sums)
    return {
        float(level): float(cell_area * (level * cumulative_counts[index] - cumulative_sums[index]))
        for index, level in enumerate(level_values)
    }
