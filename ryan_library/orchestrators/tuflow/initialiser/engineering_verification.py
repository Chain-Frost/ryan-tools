"""Read-only engineering QA on the persisted D8 grid and model geometry.

A raster crossing is an interface requiring review, not a physical inflow
hydrograph or a rule for grouping watercourses.
"""

import math
from collections import deque
from dataclasses import dataclass
from itertools import pairwise
from pathlib import Path
from typing import TypedDict

import fiona
import numpy as np
import rasterio
from numpy.typing import NDArray
from rasterio.crs import CRS
from rasterio.features import rasterize
from shapely.geometry import LineString, box
from shapely.geometry.base import BaseGeometry
from shapely.ops import unary_union

from ....functions.geometry.raster_coordinates import pixel_centre
from ....functions.hydrology.d8 import contributing_cells, incoming, next_cell
from ....functions.hydrology.profiles import equal_area_slope
from .geometry import check_dem, mask_to_polygon
from .gis_writer import feature_geometry
from .subcatchments import upstream_sizes

Cell = tuple[int, int]


@dataclass(frozen=True, slots=True)
class RoutingGrid:
    """The original (unconditioned) analysis DEM and aligned D8 directions."""

    directions: NDArray[np.int16]
    elevations: NDArray[np.float64]
    valid: NDArray[np.bool_]
    transform: rasterio.Affine
    crs: CRS

    @property
    def area(self) -> float:
        return abs(self.transform.a * self.transform.e)

    def inside(self, cell: Cell) -> bool:
        return 0 <= cell[0] < self.directions.shape[0] and 0 <= cell[1] < self.directions.shape[1]

    def mask(self, geometry: BaseGeometry, *, all_touched: bool = False) -> NDArray[np.bool_]:
        return rasterize(
            [(geometry, 1)], out_shape=self.directions.shape, transform=self.transform, all_touched=all_touched
        ).astype(bool)

    def centre(self, cell: Cell) -> tuple[float, float]:
        return pixel_centre(self.transform, *cell)

    def step(self, left: Cell, right: Cell) -> float:
        return math.hypot((left[1] - right[1]) * self.transform.a, (left[0] - right[0]) * self.transform.e)

    def cell(self, x: float, y: float) -> Cell:
        row = math.floor((y - self.transform.f) / self.transform.e)
        col = math.floor((x - self.transform.c) / self.transform.a)
        cell = (row, col)
        _require(self.inside(cell) and math.dist(self.centre(cell), (x, y)) <= 1e-6, "Not a D8 cell centre")
        return cell


def _require(condition: bool | np.bool_, message: str) -> None:
    if not condition:
        raise ValueError(message)


def _close(left: float, right: float, message: str) -> None:
    _require(math.isclose(left, right, rel_tol=1e-8, abs_tol=1e-6), message)


def _number(feature: fiona.model.Feature, field: str) -> float:
    value = feature.properties[field]
    if not isinstance(value, (int, float)) or not math.isfinite(value):
        msg = f"Invalid numeric GIS field {field}"
        raise ValueError(msg)
    return float(value)


def _integer(feature: fiona.model.Feature, field: str) -> int:
    value = _number(feature, field)
    _require(value.is_integer() and value >= 0, f"Invalid integral GIS field {field}")
    return int(value)


def _polygon(feature: fiona.model.Feature) -> BaseGeometry:
    geometry = feature_geometry(feature)
    _require(
        geometry.geom_type in {"Polygon", "MultiPolygon"} and geometry.is_valid and geometry.area > 0,
        "Invalid polygon in engineering QA",
    )
    return geometry


def _read_grid(project: Path) -> RoutingGrid:
    terrain = project / "terrain/hydrology"
    with rasterio.open(terrain / "analysis_dem.tif") as dem, rasterio.open(terrain / "d8_direction.tif") as d8:
        check_dem(dem)
        _require(
            d8.count == 1 and d8.crs == dem.crs and d8.shape == dem.shape and d8.transform == dem.transform,
            "D8 and analysis DEM grids differ",
        )
        _require(dem.transform.a > 0 and dem.transform.e < 0, "Expected north-up metre grid")
        elevations = dem.read(1).astype(np.float64)
        raw = d8.read(1)
        valid = (dem.read_masks(1) > 0) & (d8.read_masks(1) > 0) & np.isfinite(elevations)
        _require(
            bool(np.issubdtype(raw.dtype, np.integer)) and bool(np.all(np.abs(raw[valid].astype(np.int64)) <= 8)),
            "Invalid GRASS D8 direction",
        )
        directions = np.where(valid, raw, 0).astype(np.int16)
        return RoutingGrid(directions, elevations, valid, dem.transform, dem.crs)


def _rows(path: Path, grid: RoutingGrid, layer: str | None = None) -> list[fiona.model.Feature]:
    with (fiona.open(path) if layer is None else fiona.open(path, layer=layer)) as src:
        _require(bool(src.crs_wkt) and CRS.from_wkt(src.crs_wkt) == grid.crs, f"Wrong CRS: {path}, {layer}")
        return list(src)


def _union(path: Path, grid: RoutingGrid, layer: str | None = None) -> BaseGeometry:
    return unary_union([_polygon(feature) for feature in _rows(path, grid, layer)])


def _indexed(rows: list[fiona.model.Feature], field: str) -> dict[int, fiona.model.Feature]:
    result: dict[int, fiona.model.Feature] = {}
    for row in rows:
        key = _integer(row, field)
        _require(key > 0 and key not in result, f"Missing or duplicate {field}")
        result[key] = row
    return result


def _trace_entry(
    grid: RoutingGrid, labels: NDArray[np.int32], identifier: int, inlet: Cell, outlet: Cell
) -> tuple[int, float]:
    """Independently traverse the labelled basin backwards from its own entry."""
    queue: deque[tuple[Cell, float]] = deque([(inlet, grid.step(inlet, outlet))])
    count = 0
    longest = 0.0
    while queue:
        cell, distance = queue.popleft()
        count += 1
        _require(count <= labels.size, "Cycle in entry catchment")
        longest = max(longest, distance)
        for upstream in incoming(grid.directions, *cell):
            if labels[upstream] == identifier:
                queue.append((upstream, distance + grid.step(cell, upstream)))
    return count, longest


def _verify_path(
    grid: RoutingGrid,
    path: fiona.model.Feature,
    labels: NDArray[np.int32],
    identifier: int,
    inlet: Cell,
    outlet: Cell,
    longest: float,
) -> bool:
    geometry = feature_geometry(path)
    if not isinstance(geometry, LineString) or not geometry.is_valid:
        msg = "Invalid longest path"
        raise ValueError(msg)
    cells = [grid.cell(float(x), float(y)) for x, y in geometry.coords]
    _require(len(cells) >= 2 and cells[-2:] == [inlet, outlet], "Longest path terminates at wrong entry")
    _require(
        all(labels[cell] == identifier and grid.valid[cell] for cell in cells[:-1]),
        "Longest path leaves its own entry catchment",
    )
    _require(
        all(next_cell(grid.directions, *left) == right for left, right in pairwise(cells)),
        "Longest path does not follow D8",
    )
    _close(geometry.length, longest, "Path is not the longest connected route")
    _close(_number(path, "length_m"), longest, "Recorded longest path length differs")
    _close(_number(path, "source_z_m"), float(grid.elevations[cells[0]]), "Source elevation differs")
    _close(_number(path, "outlet_z_m"), float(grid.elevations[outlet]), "Outlet elevation differs")
    reverse = list(reversed(cells))
    distances = [0.0]
    for left, right in pairwise(reverse):
        distances.append(distances[-1] + grid.step(left, right))
    slope = equal_area_slope(np.asarray(distances), np.asarray([grid.elevations[cell] for cell in reverse]))
    _close(_number(path, "slope_ea"), slope, "Signed equal-area slope differs")
    return slope < 0


class EntryQA(TypedDict):
    """Individual D8 identities and per-AOI area/path checks."""

    aois: int
    entries: int
    verified_longest_paths: int
    excluded_paths: int
    negative_slopes: int
    cumulative_area_by_aoi_m2: dict[int, float]


def _entry_analysis_mask(project: Path, grid: RoutingGrid) -> NDArray[np.bool_] | None:
    """Read the actual persisted detailed-analysis cell selection, if available."""
    path = project / "model/gis/hydrology.gpkg"
    if not path.is_file():
        return None
    detailed = grid.mask(_union(path, grid, "contributing_area"))
    if "exclusions_analysis_skipped" in fiona.listlayers(path):
        detailed &= ~grid.mask(_union(path, grid, "exclusions_analysis_skipped"), all_touched=True)
    return detailed


def _entry_excluded(
    status: object, labels: NDArray[np.int32], identifier: int, detailed: NDArray[np.bool_] | None
) -> bool:
    """Refuse false exclusion labels and missing omitted-cell evidence."""
    excluded = status == "excluded_from_detailed_analysis"
    if detailed is None:
        _require(not excluded, "Excluded entry has no persisted analysis-mask evidence")
    else:
        expected = bool(np.any((labels == identifier) & ~detailed))
        _require(excluded == expected, "Entry exclusion status differs from persisted analysis mask")
    return excluded


def verify_entry_routing(project: Path) -> EntryQA:
    """Reopen entry products; independently check partition, routes and slopes."""
    grid = _read_grid(project)
    detailed = _entry_analysis_mask(project, grid)
    path = project / "model/gis/inflow_catchments.gpkg"
    aois = _indexed(_rows(path, grid, "aoi_inputs"), "aoi_id")
    entries = _indexed(_rows(path, grid, "aoi_inflow_catchments"), "catch_id")
    paths = _indexed(_rows(path, grid, "longest_flow_paths"), "catch_id")
    _require(bool(aois), "No AOI inputs")
    _require(all(_integer(row, "aoi_id") in aois for row in entries.values()), "Unknown AOI entry")
    checked: set[int] = set()
    negative = 0
    excluded = 0
    areas: dict[int, float] = {}
    for aoi_id, aoi in aois.items():
        seed = grid.mask(_polygon(aoi), all_touched=True)
        full = contributing_cells(grid.directions, seed, valid_cells=grid.valid)
        area = int(np.count_nonzero(full)) * grid.area
        areas[aoi_id] = area
        local = {key: row for key, row in entries.items() if _integer(row, "aoi_id") == aoi_id}
        polygons = {key: _polygon(row) for key, row in local.items()}
        exterior = full & ~seed
        union = unary_union(list(polygons.values()))
        expected = mask_to_polygon(exterior, grid.transform) if np.any(exterior) else None
        _require(union.is_empty if expected is None else union.equals(expected), "AOI exterior coverage differs")
        _close(sum(poly.area for poly in polygons.values()), union.area, "Overlapping entries within an AOI")
        if not local:
            continue
        _require(max(local) <= np.iinfo(np.int32).max, "Catchment identifier exceeds raster label range")
        labels = rasterize(
            [(poly, key) for key, poly in polygons.items()],
            out_shape=grid.directions.shape,
            transform=grid.transform,
            dtype="int32",
        )
        _require(np.array_equal(labels > 0, exterior), "AOI labelled exterior differs")
        values, frequencies = np.unique(labels, return_counts=True)
        counts = {int(value): int(count) for value, count in zip(values, frequencies, strict=True)}
        crossings: set[tuple[Cell, Cell]] = set()
        for key, row in local.items():
            inlet = (_integer(row, "inlet_row"), _integer(row, "inlet_col"))
            outlet = (_integer(row, "outlet_row"), _integer(row, "outlet_col"))
            _require(grid.inside(inlet) and grid.inside(outlet), "Entry outside D8 grid")
            _require(
                labels[inlet] == key and seed[outlet] and next_cell(grid.directions, *inlet) == outlet,
                "Invalid D8 entry edge",
            )
            _require((inlet, outlet) not in crossings, "Duplicate D8 entry edge")
            crossings.add((inlet, outlet))
            count, longest = _trace_entry(grid, labels, key, inlet, outlet)
            _require(count == counts.get(key, 0), "Catchment cells do not drain to their own entry")
            _close(count * grid.area, polygons[key].area, "Entry raster/polygon area differs")
            _close(_number(row, "area_m2"), polygons[key].area, "Entry local area differs")
            _close(_number(row, "aoi_total_m2"), area, "AOI cumulative area differs")
            status = row.properties["status"]
            if _entry_excluded(status, labels, key, detailed):
                excluded += 1
                continue
            _require(status == "complete" and key in paths, "Missing complete entry path")
            line = paths[key]
            _require(
                _integer(line, "aoi_id") == aoi_id and _integer(line, "flow_path_id") == key,
                "Path identity differs from entry",
            )
            negative += _verify_path(grid, line, labels, key, inlet, outlet, longest)
            checked.add(key)
    _require(checked == paths.keys(), "Extra or excluded longest path")
    return EntryQA(
        aois=len(aois),
        entries=len(entries),
        verified_longest_paths=len(checked),
        excluded_paths=excluded,
        negative_slopes=negative,
        cumulative_area_by_aoi_m2=areas,
    )


class ReachRoutingQA(TypedDict):
    """Independent raster-based cumulative area and persisted topology checks."""

    local_area_m2: float
    full_contributing_area_m2: float
    verified_channel_outlets: int
    verified_downstream_edges: int
    excluded_downstream_cells: int


def verify_reach_routing(project: Path) -> ReachRoutingQA:
    """Check local-area conservation, outlet cumulative area and downstream ownership."""
    grid = _read_grid(project)
    path = project / "model/gis/hydrology.gpkg"
    full = _union(path, grid, "contributing_area")
    mask = grid.mask(full)
    _close(int(np.count_nonzero(mask)) * grid.area, full.area, "Full contributing raster area differs")
    _require(not bool(np.any(mask & ~grid.valid)), "Invalid cell within contributing area")
    rows = _indexed(_rows(path, grid, "subcatchments"), "subcatchment_id")
    polygons = {key: _polygon(row) for key, row in rows.items()}
    _require(bool(polygons), "No reach subcatchments")
    union = unary_union(list(polygons.values()))
    _require(full.covers(union), "Local subcatchments outside contributing area")
    _close(sum(poly.area for poly in polygons.values()), union.area, "Local subcatchments overlap")
    detailed = mask.copy()
    if "exclusions_analysis_skipped" in fiona.listlayers(path):
        detailed &= ~grid.mask(_union(path, grid, "exclusions_analysis_skipped"), all_touched=True)
    _require(union.equals(mask_to_polygon(detailed, grid.transform)), "Local detailed coverage differs")
    _require(max(rows) <= np.iinfo(np.int32).max, "Reach identifier exceeds raster label range")
    owners = rasterize(
        [(poly, key) for key, poly in polygons.items()],
        out_shape=mask.shape,
        transform=grid.transform,
        dtype="int32",
    )
    cumulative = upstream_sizes(grid.directions, mask)
    complete = np.array_equal(mask, detailed)
    channels = 0
    edges = 0
    skipped = 0
    for key, row in rows.items():
        local = _number(row, "local_area_m2")
        full_local = _number(row, "full_local_area_m2")
        _close(local, polygons[key].area, "Reach local area differs")
        _require(full_local >= local - 1e-6, "Full local area smaller than detailed local area")
        if complete:
            _close(local, full_local, "Unexpected reduction in local area")
        if row.properties["type"] == "aoi_direct":
            _require(row.properties["upstream_area_m2"] is None, "Direct AOI has reach cumulative area")
            continue
        _require(row.properties["type"] == "channel_reach", "Unknown reach type")
        _require(_integer(row, "reach_id") == key, "Channel reach identity differs")
        outlet = grid.cell(_number(row, "outlet_x"), _number(row, "outlet_y"))
        _require(owners[outlet] == key, "Channel outlet outside its local subcatchment")
        _close(_number(row, "upstream_area_m2"), float(cumulative[outlet]) * grid.area, "Reach cumulative area differs")
        channels += 1
        target = row.properties["downstream_id"]
        successor = next_cell(grid.directions, *outlet)
        if successor is not None and mask[successor] and not detailed[successor]:
            skipped += 1
            continue
        expected = int(owners[successor]) if successor is not None else 0
        if expected == key:
            msg = "Reach outlet is not its final owned cell"
            raise ValueError(msg)
        _require(target == (expected or None), "Reach downstream ID differs from D8 successor")
        edges += int(expected > 0)
    return ReachRoutingQA(
        local_area_m2=union.area,
        full_contributing_area_m2=full.area,
        verified_channel_outlets=channels,
        verified_downstream_edges=edges,
        excluded_downstream_cells=skipped,
    )


class MissingFlowInterface(TypedDict):
    """Potential D8 crossing of an upstream exclusion, not a BC design."""

    excluded_cell: Cell
    downstream_cell: Cell | None
    excluded_cell_centre: tuple[float, float]
    downstream_cell_centre: tuple[float, float] | None
    status: str
    upstream_touched_cells: int
    upstream_excluded_polygon_area_m2: float


class ExclusionQA(TypedDict):
    """Exact polygon area accounting and conservative raster-interface inventory."""

    full_active_area_m2: float
    applied_exclusion_area_m2: float
    active_area_m2: float
    exclusion_touched_cells: int
    interfaces: list[MissingFlowInterface]
    interface_status: str
    unassigned_touched_cells: int
    unassigned_exclusion_area_m2: float


def _omitted_partition(
    grid: RoutingGrid,
    cell: Cell,
    touched: NDArray[np.bool_],
    seen: NDArray[np.bool_],
    applied: BaseGeometry,
) -> tuple[int, float]:
    """Assign each touched cell once to its first omitted-to-retained exit."""
    queue: deque[Cell] = deque([cell])
    count = 0
    area = 0.0
    while queue:
        current = queue.popleft()
        _require(not seen[current], "Duplicate omitted cell assignment")
        seen[current] = True
        count += 1
        x, y = grid.centre(current)
        dx, dy = grid.transform.a / 2, -grid.transform.e / 2
        area += applied.intersection(box(x - dx, y - dy, x + dx, y + dy)).area
        queue.extend(upstream for upstream in incoming(grid.directions, *current) if touched[upstream])
    return count, area


def verify_exclusion_interfaces(project: Path, *, scenario: str = "EXG") -> ExclusionQA:
    """Verify actual published exclusions and flag possible missing inflows.

    All-touched cells deliberately overbound the omitted area; cell counts
    must not be converted to exact excluded area or a runoff volume.
    """
    grid = _read_grid(project)
    path = project / "model/gis/hydrology.gpkg"
    layers = set(fiona.listlayers(path))
    aoi = _union(path, grid, "aoi")
    buffer = _union(path, grid, "aoi_buffer")
    contributing = _union(path, grid, "contributing_area")
    full = contributing.union(buffer)
    full_mask = contributing_cells(grid.directions, grid.mask(aoi, all_touched=True), valid_cells=grid.valid)
    _require(contributing.equals(mask_to_polygon(full_mask, grid.transform)), "Full upstream geometry differs from D8")
    _require(buffer.covers(aoi), "AOI buffer does not cover AOI")
    expected = full
    touched = np.zeros(grid.directions.shape, dtype=bool)
    excluded_area = 0.0
    applied: BaseGeometry | None = None
    if "exclusions_applied" in layers:
        supplied = _union(path, grid, "exclusions_supplied")
        applied = _union(path, grid, "exclusions_applied")
        _require(applied.equals(supplied.intersection(contributing)), "Applied exclusion differs from union-once area")
        _require(applied.intersection(buffer).area <= 1e-6, "Exclusion overlaps protected AOI buffer")
        expected = full.difference(applied)
        excluded_area = applied.area
        touched = grid.mask(applied, all_touched=True) & full_mask
    else:
        _require("exclusions_supplied" not in layers, "Supplied exclusion has no applied geometry")
    detail = contributing
    if "exclusions_analysis_skipped" in layers:
        _require(applied is not None, "Skipped analysis without applied exclusion")
        if applied is not None:
            _require(_union(path, grid, "exclusions_analysis_skipped").equals(applied), "Skipped geometry differs")
            detail = contributing.difference(applied)
    _require(_union(path, grid, "detailed_analysis_extent").equals(detail), "Detailed analysis geometry differs")
    active = _union(path, grid, "active_extent")
    _require(
        active.equals(expected) and buffer.difference(active).is_empty,
        "Active geometry loses protected area or retains exclusions",
    )
    _close(full.area - active.area, excluded_area, "Excluded area not removed exactly once")
    for prefix in ("2d_code", "2d_rf"):
        gis = project / "model/gis" / scenario / f"{prefix}_{scenario}_01_R.gpkg"
        _require(_union(gis, grid).equals(active), f"{prefix} differs from model-active geometry")
    location = _union(project / "model/gis" / scenario / f"2d_loc_{scenario}_01_R.gpkg", grid)
    _require(location.equals(box(*active.bounds)), "Location is not the active cardinal envelope")

    interfaces: list[MissingFlowInterface] = []
    retained = grid.mask(active, all_touched=True)
    seen = np.zeros_like(touched)
    for row, col in zip(*np.nonzero(touched), strict=True):
        cell = (int(row), int(col))
        downstream = next_cell(grid.directions, *cell) if grid.valid[cell] else None
        if downstream is not None and touched[downstream] and grid.valid[downstream]:
            continue
        status = "unresolved_missing_or_outgoing_direction"
        if downstream is not None and grid.valid[downstream]:
            status = "candidate_missing_inflow" if retained[downstream] else "unresolved_outside_active"
        if applied is None:
            msg = "Touched exclusion cell without exclusion geometry"
            raise ValueError(msg)
        count, area = _omitted_partition(grid, cell, touched, seen, applied)
        interfaces.append(
            MissingFlowInterface(
                excluded_cell=cell,
                downstream_cell=downstream,
                excluded_cell_centre=grid.centre(cell),
                downstream_cell_centre=grid.centre(downstream) if downstream is not None else None,
                status=status,
                upstream_touched_cells=count,
                upstream_excluded_polygon_area_m2=area,
            )
        )
    unassigned_count = int(np.count_nonzero(touched & ~seen))
    assigned_area = math.fsum(item["upstream_excluded_polygon_area_m2"] for item in interfaces)
    remaining_area = excluded_area - assigned_area
    _require(remaining_area >= -max(1e-6, excluded_area * 1e-8), "Exclusion interface area counted more than once")
    if not unassigned_count:
        _close(assigned_area, excluded_area, "Exclusion interface area not conserved")
    return ExclusionQA(
        full_active_area_m2=full.area,
        applied_exclusion_area_m2=excluded_area,
        active_area_m2=active.area,
        exclusion_touched_cells=int(np.count_nonzero(touched)),
        interfaces=interfaces,
        interface_status="engineering_review_required" if excluded_area > 0 else "no_exclusions",
        unassigned_touched_cells=unassigned_count,
        unassigned_exclusion_area_m2=max(0.0, remaining_area),
    )
