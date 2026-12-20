"""Native-grid terrain cropping and conservative overlap allocation.

The planning grid is used for coverage decisions only. Source values and grids
are retained in the prepared rasters; no elevation reprojection is performed.
"""

from __future__ import annotations

# Rasterio and GeoPandas do not currently expose complete type information.
# pyright: reportMissingTypeStubs=false, reportUnknownArgumentType=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownParameterType=false, reportAttributeAccessIssue=false
# pyright: reportCallIssue=false, reportGeneralTypeIssues=false
import math
import os
import re
from collections.abc import Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, cast

import fiona
import geopandas as gpd
import numpy as np
import rasterio
import rasterio.crs
import rasterio.warp
import rasterio.windows
from affine import Affine
from loguru import logger
from rasterio.enums import Resampling
from rasterio.features import geometry_mask, shapes
from rasterio.transform import array_bounds, from_origin
from rasterio.windows import Window, from_bounds
from scipy.ndimage import binary_dilation
from shapely import box as vector_box
from shapely import covers as covers_geometry
from shapely import union_all
from shapely.geometry import box, mapping, shape

from .raster_processing import RasterProfile, geotiff_creation_options


@dataclass(frozen=True, slots=True)
class AnalysisBounds:
    """Axis-aligned analysis limits in the requested projected CRS."""

    xmin: float
    ymin: float
    xmax: float
    ymax: float

    def validate(self) -> None:
        values = (self.xmin, self.ymin, self.xmax, self.ymax)
        if not all(math.isfinite(value) for value in values):
            message = f"BOUNDS must contain finite numbers, received {values!r}"
            raise ValueError(message)
        if self.xmin >= self.xmax or self.ymin >= self.ymax:
            message = f"BOUNDS must be xmin ymin xmax ymax, received {values!r}"
            raise ValueError(message)


@dataclass(frozen=True, slots=True)
class TerrainLayer:
    """One PyTUFLOW-selected terrain read in original command order."""

    order: int
    line_number: int
    source: Path
    mask: Path | None
    source_expression: str
    command_text: str


@dataclass(slots=True)
class PlannedLayer:
    """Coverage allocation and output metadata for one terrain layer."""

    layer: TerrainLayer
    output: Path
    active_cells: int
    responsibility_cells: int
    retained_cells: int
    omitted: bool
    retained_mask: np.ndarray[Any, np.dtype[np.bool_]]


@dataclass(frozen=True, slots=True)
class PlanningGrid:
    """Common coarse grid used only for coverage allocation."""

    transform: Any
    width: int
    height: int
    resolution: float
    crs: str

    @property
    def shape(self) -> tuple[int, int]:
        return self.height, self.width


def _planning_grid(bounds: AnalysisBounds, resolution: float, crs: str) -> PlanningGrid:
    if not math.isfinite(resolution) or resolution <= 0:
        message = f"PLANNING_RESOLUTION_METRES must be positive, received {resolution!r}"
        raise ValueError(message)
    width = math.ceil((bounds.xmax - bounds.xmin) / resolution)
    height = math.ceil((bounds.ymax - bounds.ymin) / resolution)
    return PlanningGrid(
        from_origin(bounds.xmin, bounds.ymax, resolution, resolution),
        width,
        height,
        resolution,
        crs,
    )


def _read_mask_geometries(mask_path: Path, destination_crs: str) -> list[dict[str, Any]]:
    if not mask_path.is_file():
        message = f"Terrain clip mask does not exist: {mask_path}"
        raise FileNotFoundError(message)
    frame = gpd.read_file(mask_path)
    if frame.crs is None:
        message = f"Terrain clip mask has no CRS: {mask_path}"
        raise ValueError(message)
    frame = frame.to_crs(destination_crs)
    geometries = [mapping(geometry) for geometry in frame.geometry.dropna() if not geometry.is_empty]
    if not geometries:
        message = f"Terrain clip mask contains no usable geometry: {mask_path}"
        raise ValueError(message)
    return geometries


def _overlap_validity(
    mask: np.ndarray[Any, Any],
    source_transform: Affine,
    destination_transform: Affine,
    destination_shape: tuple[int, int],
    *,
    require_full: bool,
) -> np.ndarray[Any, np.dtype[np.bool_]]:
    """Aggregate all intersecting native pixels on same-CRS rectilinear grids.

    The summed-area table is restricted to the caller's bounded source window.
    Unlike a sampled warp, this includes partial edge overlaps.
    """
    height, width = destination_shape
    x = (
        destination_transform.c - source_transform.c + np.arange(width + 1) * destination_transform.a
    ) / source_transform.a
    y = (
        source_transform.f - destination_transform.f - np.arange(height + 1) * destination_transform.e
    ) / -source_transform.e
    c0 = np.floor(x[:-1]).astype(np.int64)
    c1 = np.ceil(x[1:]).astype(np.int64)
    r0 = np.floor(y[:-1]).astype(np.int64)
    r1 = np.ceil(y[1:]).astype(np.int64)
    full = ((r0 >= 0) & (r1 <= mask.shape[0]))[:, None] & ((c0 >= 0) & (c1 <= mask.shape[1]))[None, :]
    c0 = np.clip(c0, 0, mask.shape[1])
    c1 = np.clip(c1, 0, mask.shape[1])
    r0 = np.clip(r0, 0, mask.shape[0])
    r1 = np.clip(r1, 0, mask.shape[0])
    integral = np.zeros((mask.shape[0] + 1, mask.shape[1] + 1), dtype=np.int64)
    integral[1:, 1:] = mask > 0
    np.cumsum(integral, axis=0, out=integral)
    np.cumsum(integral, axis=1, out=integral)
    count = integral[np.ix_(r1, c1)] - integral[np.ix_(r0, c1)] - integral[np.ix_(r1, c0)] + integral[np.ix_(r0, c0)]
    if not require_full:
        return count > 0
    size = (r1 - r0)[:, None] * (c1 - c0)[None, :]
    return full & (size > 0) & (count == size)


def _native_mask_on_grid(
    layer: TerrainLayer,
    grid: PlanningGrid,
    resampling: Resampling,
) -> np.ndarray[Any, np.dtype[np.bool_]]:
    """Aggregate real native validity masks in bounded windows, without lossy overviews.

    MAX reports any source elevations for the inventory. MIN certifies every
    contributing source pixel is valid; uncertain cells cannot erase lower terrain.
    """
    output = np.zeros(grid.shape, dtype=bool)
    with rasterio.open(layer.source) as source:
        scale = max(1.0, grid.resolution / source.res[0]) * max(1.0, grid.resolution / source.res[1])
        block = max(1, min(256, int(math.sqrt(4_000_000 / scale))))
        for row in range(0, grid.height, block):
            for col in range(0, grid.width, block):
                destination = Window(col, row, min(block, grid.width - col), min(block, grid.height - row))
                tile_transform = rasterio.windows.transform(destination, grid.transform)
                west, south, east, north = array_bounds(int(destination.height), int(destination.width), tile_transform)
                if (
                    east <= source.bounds.left
                    or west >= source.bounds.right
                    or north <= source.bounds.bottom
                    or south >= source.bounds.top
                ):
                    continue
                requested = from_bounds(west, south, east, north, source.transform)
                c0 = max(0, math.floor(requested.col_off) - 1)
                c1 = min(source.width, math.ceil(requested.col_off + requested.width) + 1)
                r0 = max(0, math.floor(requested.row_off) - 1)
                r1 = min(source.height, math.ceil(requested.row_off + requested.height) + 1)
                if c0 >= c1 or r0 >= r1:
                    continue
                if (c1 - c0) * (r1 - r0) > 16_000_000:
                    if resampling == Resampling.min:
                        continue  # Cannot certify full native coverage; preserve lower-priority raster.
                    message = f"Source mask window too large for native QA: {layer.source}; refine the planning grid"
                    raise ValueError(message)
                source_window = Window(c0, r0, c1 - c0, r1 - r0)
                source_mask = source.read_masks(1, window=source_window)
                source_mask[~np.isfinite(source.read(1, window=source_window))] = 0
                valid = _overlap_validity(
                    source_mask,
                    rasterio.windows.transform(source_window, source.transform),
                    tile_transform,
                    (int(destination.height), int(destination.width)),
                    require_full=resampling == Resampling.min,
                )
                output[row : row + int(destination.height), col : col + int(destination.width)] = valid
    return output


def _confirmed_replacement(
    layer: TerrainLayer,
    grid: PlanningGrid,
    bounds: AnalysisBounds,
) -> np.ndarray[Any, np.dtype[np.bool_]]:
    """Certify valid native pixels and complete polygon-clip coverage per cell."""
    confirmed = _native_mask_on_grid(layer, grid, Resampling.min)
    if not confirmed.any():
        return confirmed
    xs = grid.transform.c + np.arange(grid.width) * grid.resolution
    ys = grid.transform.f - np.arange(grid.height) * grid.resolution
    confirmed &= (
        (xs[None, :] >= bounds.xmin)
        & (xs[None, :] + grid.resolution <= bounds.xmax)
        & (ys[:, None] <= bounds.ymax)
        & (ys[:, None] - grid.resolution >= bounds.ymin)
    )
    if layer.mask is None or not confirmed.any():
        return confirmed
    polygon = union_all([shape(item) for item in _read_mask_geometries(layer.mask, grid.crs)])
    if not polygon.is_valid:
        message = f"Invalid TGC polygon clip: {layer.mask}"
        raise ValueError(message)
    for row in range(0, grid.height, 256):
        for col in range(0, grid.width, 256):
            tile = confirmed[row : row + 256, col : col + 256]
            rows, cols = np.nonzero(tile)
            if not rows.size:
                continue
            west = grid.transform.c + (col + cols) * grid.resolution
            north = grid.transform.f - (row + rows) * grid.resolution
            rectangles = vector_box(west, north - grid.resolution, west + grid.resolution, north)
            tile[rows, cols] &= np.asarray(covers_geometry(polygon, rectangles), dtype=bool)
    return confirmed


def _coverage_mask(
    layer: TerrainLayer,
    grid: PlanningGrid,
    bounds: AnalysisBounds,
) -> np.ndarray[Any, np.dtype[np.bool_]]:
    if not layer.source.is_file():
        message = f"Terrain raster does not exist: {layer.source}"
        raise FileNotFoundError(message)
    with rasterio.Env(GDAL_CACHEMAX=256), rasterio.open(layer.source) as source:
        if source.count != 1:
            message = f"Terrain must contain exactly one band: {layer.source} has {source.count}"
            raise ValueError(message)
        if cast("rasterio.crs.CRS | None", source.crs) is None:
            message = f"Terrain has no CRS: {layer.source}"
            raise ValueError(message)
        if source.crs != rasterio.crs.CRS.from_string(grid.crs):
            message = f"Terrain CRS must be {grid.crs}: {layer.source} is {source.crs}"
            raise ValueError(message)
        if source.nodata is None:
            message = f"Terrain must declare NoData before safe overlap trimming: {layer.source}"
            raise ValueError(message)
        if not source.transform.is_rectilinear or source.transform.a <= 0 or source.transform.e >= 0:
            message = f"Terrain must use a north-up rectilinear grid: {layer.source}"
            raise ValueError(message)
    coverage = _native_mask_on_grid(layer, grid, Resampling.max)

    analysis_geometry = mapping(box(bounds.xmin, bounds.ymin, bounds.xmax, bounds.ymax))
    coverage &= geometry_mask(
        [analysis_geometry],
        out_shape=grid.shape,
        transform=grid.transform,
        invert=True,
        all_touched=True,
    )
    if layer.mask is not None:
        coverage &= geometry_mask(
            _read_mask_geometries(layer.mask, grid.crs),
            out_shape=grid.shape,
            transform=grid.transform,
            invert=True,
            all_touched=True,
        )
    return coverage


def _buffer_binary(mask: np.ndarray[Any, np.dtype[np.bool_]], cells: int) -> np.ndarray[Any, np.dtype[np.bool_]]:
    if cells <= 0 or not mask.any():
        return mask.copy()
    axis = np.arange(-cells, cells + 1)
    yy, xx = np.meshgrid(axis, axis, indexing="ij")
    structure = (xx * xx + yy * yy) <= cells * cells
    return np.asarray(binary_dilation(mask, structure=structure), dtype=bool)


def allocate_retained_coverage(
    coverages: Sequence[np.ndarray[Any, np.dtype[np.bool_]]],
    buffer_cells: int,
    replacements: Sequence[np.ndarray[Any, np.dtype[np.bool_]]] | None = None,
) -> list[tuple[np.ndarray[Any, np.dtype[np.bool_]], int]]:
    """Remove lower-priority data only under conservatively certified coverage."""
    if not coverages:
        return []
    shape = coverages[0].shape
    if any(coverage.shape != shape for coverage in coverages):
        message = "All planning coverage masks must share one shape"
        raise ValueError(message)
    confirmed = coverages if replacements is None else replacements
    if len(confirmed) != len(coverages) or any(item.shape != shape for item in confirmed):
        message = "Confirmed replacement masks must match source layers and grid"
        raise ValueError(message)

    later_certified = np.zeros(shape, dtype=bool)
    retained_reversed: list[tuple[np.ndarray[Any, np.dtype[np.bool_]], int]] = []
    for coverage, replacement in reversed(tuple(zip(coverages, confirmed, strict=True))):
        responsibility = coverage & ~later_certified
        retained = coverage & _buffer_binary(responsibility, buffer_cells)
        retained_reversed.append((retained, int(np.count_nonzero(responsibility))))
        later_certified |= replacement
    retained_reversed.reverse()
    return retained_reversed


def _safe_output_name(layer: TerrainLayer) -> str:
    safe_stem = re.sub(r"[^A-Za-z0-9._-]+", "_", layer.source.stem).strip("._") or "terrain"
    return f"{layer.order:03d}_{safe_stem}_cropped.tif"


def build_plan(
    layers: Sequence[TerrainLayer],
    output_directory: Path,
    bounds: AnalysisBounds,
    crs: str,
    planning_resolution: float,
    seam_buffer: float,
    *,
    max_cells: int | None = None,
) -> tuple[PlanningGrid, list[PlannedLayer]]:
    """Inspect source coverage and calculate buffered retained areas."""
    if not math.isfinite(seam_buffer) or seam_buffer < 0:
        message = f"SEAM_BUFFER_METRES must be non-negative, received {seam_buffer!r}"
        raise ValueError(message)
    bounds.validate()
    projected = rasterio.crs.CRS.from_string(crs)
    if not projected.is_projected or not math.isclose(projected.linear_units_factor[1], 1.0):
        msg = "Terrain crop CRS must be projected in metres"
        raise ValueError(msg)
    if not layers:
        msg = "At least one terrain layer is required"
        raise ValueError(msg)
    grid = _planning_grid(bounds, planning_resolution, crs)
    if max_cells is not None and (max_cells <= 0 or grid.width * grid.height > max_cells):
        msg = f"Unsafe terrain planning grid size {grid.width}x{grid.height}; change planning resolution"
        raise ValueError(msg)
    coverages: list[np.ndarray[Any, np.dtype[np.bool_]]] = []
    replacements: list[np.ndarray[Any, np.dtype[np.bool_]]] = []
    for index, layer in enumerate(layers, start=1):
        logger.info("Inspecting terrain coverage {}/{}: {}", index, len(layers), layer.source)
        coverages.append(_coverage_mask(layer, grid, bounds))
        replacements.append(_confirmed_replacement(layer, grid, bounds))
    buffer_cells = math.ceil(seam_buffer / planning_resolution)
    allocations = allocate_retained_coverage(coverages, buffer_cells, replacements)
    destination = output_directory.absolute()
    plan = [
        PlannedLayer(
            layer=layer,
            output=destination / _safe_output_name(layer),
            active_cells=int(np.count_nonzero(coverage)),
            responsibility_cells=responsibility_cells,
            retained_cells=int(np.count_nonzero(retained)),
            omitted=not retained.any(),
            retained_mask=retained,
        )
        for layer, coverage, (retained, responsibility_cells) in zip(layers, coverages, allocations, strict=True)
    ]
    return grid, plan


def _source_window(source: Any, bounds: tuple[float, float, float, float]) -> Window:
    left, bottom, right, top = bounds
    col_start = math.floor((left - source.transform.c) / source.transform.a)
    col_stop = math.ceil((right - source.transform.c) / source.transform.a)
    row_start = math.floor((source.transform.f - top) / -source.transform.e)
    row_stop = math.ceil((source.transform.f - bottom) / -source.transform.e)
    col_start = max(0, min(source.width, col_start))
    col_stop = max(0, min(source.width, col_stop))
    row_start = max(0, min(source.height, row_start))
    row_stop = max(0, min(source.height, row_stop))
    if col_start >= col_stop or row_start >= row_stop:
        message = "Retained coverage does not intersect the source raster"
        raise ValueError(message)
    width, height = col_stop - col_start, row_stop - row_start
    return Window(col_start, row_start, width, height)


def _retained_bounds(
    mask: np.ndarray[Any, np.dtype[np.bool_]], grid: PlanningGrid
) -> tuple[float, float, float, float]:
    rows, cols = np.nonzero(mask)
    if rows.size == 0:
        message = "Cannot calculate bounds for empty retained coverage"
        raise ValueError(message)
    row_start, row_stop = int(rows.min()), int(rows.max()) + 1
    col_start, col_stop = int(cols.min()), int(cols.max()) + 1
    transform = rasterio.windows.transform(
        Window(col_start, row_start, col_stop - col_start, row_stop - row_start),
        grid.transform,
    )
    west, south, east, north = array_bounds(row_stop - row_start, col_stop - col_start, transform)
    return west, south, east, north


def _output_profile(source: Any, window: Window, output_profile: RasterProfile) -> dict[str, Any]:
    profile = dict(source.profile)
    width, height = int(window.width), int(window.height)
    options = dict(option.split("=", maxsplit=1) for option in geotiff_creation_options(output_profile, "ALL_CPUS"))
    profile.update(
        driver="GTiff",
        width=width,
        height=height,
        transform=rasterio.windows.transform(window, source.transform),
        compress=options["COMPRESS"],
        predictor=int(options["PREDICTOR"]),
        BIGTIFF=options["BIGTIFF"],
        NUM_THREADS=options["NUM_THREADS"],
        tiled=False,
    )
    profile.pop("blockxsize", None)
    profile.pop("blockysize", None)
    return profile


def _native_retention(
    planned: PlannedLayer,
    grid: PlanningGrid,
    transform: Affine,
    shape: tuple[int, int],
) -> np.ndarray[Any, np.dtype[np.bool_]]:
    """Retain any native cell intersecting the allocated planning coverage."""
    requested = from_bounds(*array_bounds(*shape, transform), grid.transform)
    c0 = max(0, math.floor(requested.col_off) - 1)
    c1 = min(grid.width, math.ceil(requested.col_off + requested.width) + 1)
    r0 = max(0, math.floor(requested.row_off) - 1)
    r1 = min(grid.height, math.ceil(requested.row_off + requested.height) + 1)
    if c0 >= c1 or r0 >= r1:
        return np.zeros(shape, dtype=bool)
    if (c1 - c0) * (r1 - r0) > 16_000_000:
        msg = "Native retention window too large; refine terrain crop bounds or planning grid"
        raise ValueError(msg)
    return _overlap_validity(
        planned.retained_mask[r0:r1, c0:c1],
        rasterio.windows.transform(Window(c0, r0, c1 - c0, r1 - r0), grid.transform),
        transform,
        shape,
        require_full=False,
    )


def _verify_native_crop(
    source: Any, source_window: Window, planned: PlannedLayer, grid: PlanningGrid, bounds: AnalysisBounds
) -> None:
    """Read back the retained native grid; refuse changed masks or elevations."""
    with rasterio.open(planned.output) as output:
        if (
            output.crs != source.crs
            or output.dtypes != source.dtypes
            or output.width != source_window.width
            or output.height != source_window.height
            or output.transform != rasterio.windows.transform(source_window, source.transform)
        ):
            msg = f"Prepared native grid metadata changed: {planned.output}"
            raise ValueError(msg)
        for _, window in output.block_windows(1):
            native = Window(
                source_window.col_off + window.col_off,
                source_window.row_off + window.row_off,
                window.width,
                window.height,
            )
            raw = source.read(1, window=native)
            transform = rasterio.windows.transform(native, source.transform)
            expected = (source.read_masks(1, window=native) > 0) & np.isfinite(raw)
            expected &= _native_retention(planned, grid, transform, raw.shape)
            expected &= geometry_mask(
                [mapping(box(bounds.xmin, bounds.ymin, bounds.xmax, bounds.ymax))],
                out_shape=raw.shape,
                transform=transform,
                invert=True,
                all_touched=True,
            )
            actual = output.read_masks(1, window=window) > 0
            if not np.array_equal(actual, expected) or not np.array_equal(
                output.read(1, window=window)[actual], raw[expected]
            ):
                msg = f"Prepared terrain lost native priority coverage or values: {planned.output}"
                raise ValueError(msg)


def write_layer(
    planned: PlannedLayer,
    grid: PlanningGrid,
    bounds: AnalysisBounds,
    *,
    output_profile: RasterProfile = "tuflow",
    conservative_native: bool = False,
) -> None:
    """Write a non-overwriting native-grid copy of the retained terrain.

    The initialiser opts into overlap-based retention at native pixel edges.
    The standalone bounds-based crop retains its existing centre-based policy.
    """
    retained_bounds = _retained_bounds(planned.retained_mask, grid)
    requested = (bounds.xmin, bounds.ymin, bounds.xmax, bounds.ymax)
    intersected = (
        max(retained_bounds[0], requested[0]),
        max(retained_bounds[1], requested[1]),
        min(retained_bounds[2], requested[2]),
        min(retained_bounds[3], requested[3]),
    )
    with rasterio.open(planned.layer.source) as source:
        source_bounds = (
            source.bounds.left,
            source.bounds.bottom,
            source.bounds.right,
            source.bounds.top,
        )
        clipped = (
            max(intersected[0], source_bounds[0]),
            max(intersected[1], source_bounds[1]),
            min(intersected[2], source_bounds[2]),
            min(intersected[3], source_bounds[3]),
        )
        source_window = _source_window(source, clipped)
        profile = _output_profile(source, source_window, output_profile)
        planned.output.parent.mkdir(parents=True, exist_ok=True)
        retained_source = planned.retained_mask.view(np.uint8)
        descriptor = os.open(planned.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL)
        os.close(descriptor)
        complete = False
        try:
            with rasterio.open(planned.output, "w", **profile) as destination:
                destination.update_tags(0, **source.tags())
                destination.update_tags(1, **source.tags(1))
                for _, destination_window in destination.block_windows(1):
                    read_window = Window(
                        source_window.col_off + destination_window.col_off,
                        source_window.row_off + destination_window.row_off,
                        destination_window.width,
                        destination_window.height,
                    )
                    data = source.read(1, window=read_window)
                    source_valid = (source.read_masks(1, window=read_window) > 0) & np.isfinite(data)
                    destination_transform = rasterio.windows.transform(read_window, source.transform)
                    if conservative_native:
                        retained = _native_retention(planned, grid, destination_transform, data.shape)
                    else:
                        retained = np.zeros(data.shape, dtype=np.uint8)
                        rasterio.warp.reproject(
                            source=retained_source,
                            destination=retained,
                            src_transform=grid.transform,
                            src_crs=grid.crs,
                            dst_transform=destination_transform,
                            dst_crs=source.crs,
                            resampling=Resampling.nearest,
                        )
                    inside = geometry_mask(
                        [mapping(box(bounds.xmin, bounds.ymin, bounds.xmax, bounds.ymax))],
                        out_shape=data.shape,
                        transform=destination_transform,
                        invert=True,
                        all_touched=conservative_native,
                    )
                    valid = source_valid & (retained > 0) & inside
                    # Discovery rejects sources without a nodata value.
                    data[~valid] = cast("float", source.nodata)
                    destination.write(data, 1, window=destination_window)
            if conservative_native:
                _verify_native_crop(source, source_window, planned, grid, bounds)
            complete = True
        finally:
            if not complete:
                planned.output.unlink(missing_ok=True)


def _qa_properties(planned: PlannedLayer | None, area_m2: float, method: str) -> dict[str, Any]:
    """Common attributes preserve source identity and TGC precedence in QGIS."""
    return {
        "layer_order": planned.layer.order if planned is not None else 0,
        "tgc_line": planned.layer.line_number if planned is not None else 0,
        "source": str(planned.layer.source) if planned is not None else "",
        "clip": str(planned.layer.mask) if planned is not None and planned.layer.mask else "",
        "output": str(planned.output) if planned is not None and not planned.omitted else "",
        "area_m2": area_m2,
        "method": method,
    }


def _qa_add_geometry(
    path: Path,
    layer: str,
    geometry: dict[str, Any],
    planned: PlannedLayer | None,
    method: str,
) -> None:
    with fiona.open(path, mode="a", layer=layer) as output:
        output.write(
            {
                "geometry": geometry,
                "properties": _qa_properties(planned, float(shape(geometry).area), method),
            }
        )


def _qa_add_mask(
    path: Path,
    layer: str,
    mask: np.ndarray[Any, np.dtype[np.bool_]],
    grid: PlanningGrid,
    planned: PlannedLayer | None,
    method: str,
) -> None:
    if not mask.any():
        return
    with fiona.open(path, mode="a", layer=layer) as output:
        for geometry, value in shapes(mask.astype("uint8"), mask=mask, transform=grid.transform):
            if value == 1:
                output.write(
                    {
                        "geometry": geometry,
                        "properties": _qa_properties(planned, float(shape(geometry).area), method),
                    }
                )


def write_coverage_qa(
    output_directory: Path,
    grid: PlanningGrid,
    bounds: AnalysisBounds,
    plan: Sequence[PlannedLayer],
    *,
    certify_native: bool = False,
    relative_to: Path | None = None,
) -> dict[str, Any]:
    """Publish an auditable QGIS GPKG of source and final coverage at planning resolution.

    Source footprints are full rectangular raster bounds. All other per-layer
    polygonised coverage uses valid-data masks after any supplied TGC polygon
    clip, restricted to the requested bounding box. This is not native-cell
    coverage verification and must not replace TUFLOW equivalence testing.
    Optional native certification separately requires full source-pixel coverage
    of each planning cell by at least one final source, not just any valid pixel.
    """
    path = output_directory / "terrain_coverage_qa.gpkg"
    if path.exists():
        message = f"Refusing to overwrite existing terrain coverage QA: {path}"
        raise FileExistsError(message)
    schema = {
        "geometry": "Polygon",
        "properties": {
            "layer_order": "int",
            "tgc_line": "int",
            "source": "str",
            "clip": "str",
            "output": "str",
            "area_m2": "float",
            "method": "str",
        },
    }
    names = (
        "original_raster_footprints",
        "original_valid_coverage",
        "clipped_out",
        "minimum_coverage_extent",
        "final_clipped_extent",
        "coverage_gaps",
        "lost_valid_coverage",
    )
    for name in names:
        with fiona.open(path, mode="w", driver="GPKG", layer=name, crs=grid.crs, schema=schema):
            pass

    requested_geometry = mapping(box(bounds.xmin, bounds.ymin, bounds.xmax, bounds.ymax))
    _qa_add_geometry(path, "minimum_coverage_extent", requested_geometry, None, "requested_exact_bounds")
    original_union = np.zeros(grid.shape, dtype=bool)
    final_union = np.zeros(grid.shape, dtype=bool)
    certified_union = np.zeros(grid.shape, dtype=bool) if certify_native else None
    priority_loss = 0
    for planned in reversed(plan) if certify_native else plan:
        reported = replace(planned, output=planned.output.relative_to(relative_to)) if relative_to else planned
        with rasterio.open(planned.layer.source) as source:
            _qa_add_geometry(
                path,
                "original_raster_footprints",
                mapping(box(*source.bounds)),
                reported,
                "full_raster_bounds_including_nodata",
            )
        original = _coverage_mask(planned.layer, grid, bounds)
        final = (
            _coverage_mask(replace(planned.layer, source=planned.output), grid, bounds)
            if not planned.omitted
            else np.zeros(grid.shape, dtype=bool)
        )
        _qa_add_mask(path, "original_valid_coverage", original, grid, reported, "original_planning_valid")
        _qa_add_mask(path, "clipped_out", original & ~final, grid, reported, "removed_planning_valid")
        _qa_add_mask(path, "final_clipped_extent", final, grid, reported, "written_raster_planning_valid")
        original_union |= original
        final_union |= final
        if certified_union is not None:
            priority_loss += int(np.count_nonzero(original & ~final & ~certified_union))
            if not planned.omitted:
                certified_union |= _confirmed_replacement(replace(planned.layer, source=planned.output), grid, bounds)

    required = geometry_mask(
        [requested_geometry],
        out_shape=grid.shape,
        transform=grid.transform,
        invert=True,
        all_touched=True,
    )
    gap = required & ~final_union
    lost = original_union & ~final_union
    _qa_add_mask(path, "coverage_gaps", gap, grid, None, "uncovered_required_planning_cells")
    _qa_add_mask(path, "lost_valid_coverage", lost, grid, None, "valid_original_missing_after_crop")
    result: dict[str, Any] = {
        "gpkg": str(path.relative_to(relative_to) if relative_to else path),
        "planning_resolution_m": grid.resolution,
        "original_uncovered_planning_cells": int(np.count_nonzero(required & ~original_union)),
        "final_uncovered_planning_cells": int(np.count_nonzero(gap)),
        "lost_original_planning_cells": int(np.count_nonzero(lost)),
        "method": "overview_aware_planning_masks_not_native_resolution_verification",
    }
    if certified_union is not None:
        result["uncertified_native_planning_cells"] = int(np.count_nonzero(required & ~certified_union))
        result["unpreserved_priority_source_cells"] = priority_loss
    return result
