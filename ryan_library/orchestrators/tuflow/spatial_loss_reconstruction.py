"""Reconstruct bounded regular-grid loss assignments from selected PyTUFLOW inputs.

The caller supplies the active cell-centre grid and optional rainfall membership.
No TUFLOW control grammar or native hydraulic behaviour is inferred here.
"""

from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path

import fiona
import numpy as np
import rasterio
import rasterio.crs
import rasterio.io
from shapely.geometry import Point, shape
from shapely.geometry.base import BaseGeometry

from ...functions.geometry.raster_coordinates import pixel_centre
from ...functions.tuflow.loss_combinations import (
    CellAssignment,
    EffectiveLossGroup,
    ObservedPair,
    ResolvedPairInventory,
    UnresolvedLossCombinationError,
    group_observed_pairs,
    observed_pairs_from_assignments,
)
from .rainfall_input_audit import RunAudit, SelectedInput, SoilDefinition


@dataclass(frozen=True, slots=True)
class _CellGrid:
    width: int
    height: int
    transform: rasterio.Affine
    crs: rasterio.crs.CRS
    cells: tuple[int, ...]


def _identifier(raw: object) -> int:
    try:
        value = Decimal(str(raw))
    except InvalidOperation as exc:
        message = f"Invalid assignment ID {raw!r}"
        raise UnresolvedLossCombinationError(message) from exc
    if not value.is_finite() or value != value.to_integral_value() or not 1 <= value <= 32767:
        message = f"Unsupported assignment ID {raw!r}"
        raise UnresolvedLossCombinationError(message)
    return int(value)


def _active_grid(path: Path) -> _CellGrid:
    with rasterio.open(path) as src:
        if src.count != 1 or not src.crs or not src.crs.is_projected:
            message = "Active-cell grid must have one band and a projected CRS"
            raise UnresolvedLossCombinationError(message)
        values = src.read(1)
        valid = src.read_masks(1) != 0
        if bool(np.any(valid & ~np.isin(values, (0, 1)))):
            message = "Active-cell mask must be binary"
            raise UnresolvedLossCombinationError(message)
        cells = tuple(int(index) for index in np.flatnonzero(valid & (values == 1)))
        if not cells:
            message = "Active-cell grid has no selected cells"
            raise UnresolvedLossCombinationError(message)
        return _CellGrid(src.width, src.height, src.transform, src.crs, cells)


def _require_alignment(src: rasterio.io.DatasetReader, grid: _CellGrid) -> None:
    if (src.count, src.width, src.height, src.transform, src.crs) != (
        1,
        grid.width,
        grid.height,
        grid.transform,
        grid.crs,
    ):
        message = "Assignment/footprint raster must align exactly to the supplied active grid"
        raise UnresolvedLossCombinationError(message)


def _source(item: SelectedInput) -> str:
    return f"{item.control_file}:{item.line_number} {item.command}"


def _single_file(item: SelectedInput) -> tuple[Path, str | None]:
    if len(item.files) != 1 or "|" in item.value:
        message = f"Unsupported compound assignment command: {_source(item)}"
        raise UnresolvedLossCombinationError(message)
    selected = item.files[0]
    return Path(selected.path), selected.layer


def _raster_assignments(item: SelectedInput, grid: _CellGrid) -> list[CellAssignment]:
    path, layer = _single_file(item)
    if layer is not None:
        message = f"Unsupported raster layer selector: {path}"
        raise UnresolvedLossCombinationError(message)
    groups: dict[int, list[int]] = defaultdict(list)
    with rasterio.open(path) as src:
        _require_alignment(src, grid)
        values = src.read(1).ravel()
        valid = src.read_masks(1).ravel() != 0
        for cell in grid.cells:
            if not valid[cell]:
                message = f"Unresolved raster assignment at active cell {cell}: {path}"
                raise UnresolvedLossCombinationError(message)
            groups[_identifier(values[cell])].append(cell)
    return [CellAssignment(value, f"{_source(item)} {path}", tuple(cells)) for value, cells in groups.items()]


def _polygon_assignments(
    item: SelectedInput, grid: _CellGrid, centres: dict[int, Point], field_names: set[str]
) -> list[CellAssignment]:
    path, layer = _single_file(item)
    if path.suffix.casefold() == ".gpkg" and layer is None:
        message = f"Unresolved GeoPackage layer: {path}"
        raise UnresolvedLossCombinationError(message)
    collection = fiona.open(path, layer=layer) if layer is not None else fiona.open(path)
    with collection as src:
        if not src.crs_wkt or rasterio.crs.CRS.from_wkt(src.crs_wkt) != grid.crs:
            message = f"Assignment polygon CRS does not match the active grid: {path}"
            raise UnresolvedLossCombinationError(message)
        fields = list(src.schema["properties"])
        if not fields or fields[0].casefold() not in field_names:
            message = f"Unrecognized first assignment attribute: {path}"
            raise UnresolvedLossCombinationError(message)
        assignments: list[CellAssignment] = []
        seen: dict[int, int] = {}
        for ordinal, feature in enumerate(src, 1):
            if feature.geometry is None:
                message = f"Missing assignment geometry: {path}"
                raise UnresolvedLossCombinationError(message)
            geometry = shape(feature.geometry)
            if geometry.geom_type not in {"Polygon", "MultiPolygon"} or not geometry.is_valid or geometry.is_empty:
                message = f"Unsupported assignment polygon: {path}"
                raise UnresolvedLossCombinationError(message)
            value = _identifier(feature.properties[fields[0]])
            members = _polygon_members(geometry, centres, seen, value, path)
            identity = f"{path} layer {layer or src.name} feature ordinal {ordinal}"
            assignments.append(CellAssignment(value, f"{_source(item)} {identity}", members))
    return assignments


def _polygon_members(
    geometry: BaseGeometry, centres: dict[int, Point], seen: dict[int, int], value: int, path: Path
) -> tuple[int, ...]:
    members: list[int] = []
    for cell, point in centres.items():
        if geometry.touches(point):
            message = f"Ambiguous cell centre on polygon boundary: {path}, cell {cell}"
            raise UnresolvedLossCombinationError(message)
        if geometry.contains(point):
            if cell in seen and seen[cell] != value:
                message = f"Conflicting polygon IDs in one layer: {path}, cell {cell}"
                raise UnresolvedLossCombinationError(message)
            seen[cell] = value
            members.append(cell)
    return tuple(members)


def _footprint_cells(path: Path, grid: _CellGrid) -> tuple[int, ...]:
    with rasterio.open(path) as src:
        _require_alignment(src, grid)
        values = src.read(1).ravel()
        valid = src.read_masks(1).ravel() != 0
        selected: list[int] = []
        for cell in grid.cells:
            if not valid[cell] or values[cell] not in (0, 1):
                message = f"Unresolved rainfall footprint at active cell {cell}"
                raise UnresolvedLossCombinationError(message)
            if values[cell] == 1:
                selected.append(cell)
        return tuple(selected)


def _assignment_commands(
    run: RunAudit, grid: _CellGrid, centres: dict[int, Point]
) -> tuple[list[CellAssignment], list[CellAssignment]]:
    materials: list[CellAssignment] = []
    soils: list[CellAssignment] = []
    for item in run.selected_inputs:
        command = item.command.casefold()
        if command in {"quadtree control file", "start 2d domain", "end 2d domain"} or (
            command == "sgs" and item.value.casefold() != "off"
        ):
            message = f"Unsupported spatial domain configuration: {_source(item)}"
            raise UnresolvedLossCombinationError(message)
        if command.startswith(("set mat", "read gis mat", "read grid mat")):
            target, label, fields = materials, "mat", {"material"}
        elif command.startswith(("set soil", "read gis soil", "read grid soil")):
            target, label, fields = soils, "soil", {"soil", "soil_id"}
        else:
            continue
        if command == f"set {label}":
            target.append(CellAssignment(_identifier(item.value), _source(item)))
        elif command == f"read gis {label}":
            target.extend(_polygon_assignments(item, grid, centres, fields))
        elif command == f"read grid {label}":
            target.extend(_raster_assignments(item, grid))
        else:
            message = f"Unsupported assignment or soil layer command: {_source(item)}"
            raise UnresolvedLossCombinationError(message)
    return materials, soils


def reconstruct_loss_pairs(
    run: RunAudit,
    active_grid: Path,
    *,
    rainfall_footprint: Path | None = None,
) -> ResolvedPairInventory:
    """Reconstruct selected Set/Read GIS/Read Grid assignments on a supplied regular grid.

    The result is conditional on the supplied grid's run identity and active extent.
    Do not certify native active-cell counts or area from this calculation alone.
    Compound commands, layered soils, SGS, Quadtree, ambiguous geometry, and missing
    raster values fail closed instead of silently modifying the model semantics.
    """
    if any(finding.code == "MODEL_CONTEXT_UNRESOLVED" for finding in run.findings):
        message = "Cannot reconstruct an unresolved model context"
        raise UnresolvedLossCombinationError(message)
    grid = _active_grid(active_grid)
    centres = {cell: Point(*pixel_centre(grid.transform, *divmod(cell, grid.width))) for cell in grid.cells}
    materials, soils = _assignment_commands(run, grid, centres)
    footprint = _footprint_cells(rainfall_footprint, grid) if rainfall_footprint is not None else None
    return observed_pairs_from_assignments(grid.cells, materials, soils, rainfall_cells=footprint)


def _unsupported_loss_control(item: SelectedInput) -> bool:
    command = item.command.casefold()
    if set(command.split()).intersection({"groundwater", "gwd", "gwl", "interflow"}):
        return True
    return command.startswith(
        (
            "global rainfall initial loss",
            "global rainfall continuing loss",
            "global rainfall use material loss",
            "soil initial loss",
            "soil negative rainfall",
            "set soil thickness",
            "read gis soil thickness",
            "read grid soil thickness",
            "set soil base elevation",
            "read gis soil base elevation",
            "read grid soil base elevation",
        )
    )


def group_run_loss_pairs(run: RunAudit, observed: Sequence[ObservedPair]) -> tuple[EffectiveLossGroup, ...]:
    """Group observed pairs only where run-level loss controls are understood."""
    if any(finding.code == "MODEL_CONTEXT_UNRESOLVED" for finding in run.findings):
        message = "Cannot group losses in an unresolved model context"
        raise UnresolvedLossCombinationError(message)
    unsupported = [item.command for item in run.selected_inputs if _unsupported_loss_control(item)]
    if unsupported:
        message = f"Run-level loss overrides require separate qualification: {unsupported}"
        raise UnresolvedLossCombinationError(message)
    soil_definitions = {soil.soil_id: soil for soil in run.soils}
    if any(pair.soil_id == -1 for pair in observed):
        unresolved_soils = any(finding.code == "SOIL_UNRESOLVED" for finding in run.findings)
        assigned_soils = any(
            item.command.casefold().startswith(("set soil", "read gis soil", "read grid soil"))
            for item in run.selected_inputs
        )
        if run.soils or unresolved_soils or assigned_soils:
            message = "Missing Soil_ID assignment while soil data may be active or unresolved"
            raise UnresolvedLossCombinationError(message)
        soil_definitions[-1] = SoilDefinition(-1, "NONE", (), "defined")
    return group_observed_pairs(
        observed, {material.material_id: material for material in run.materials}, soil_definitions
    )
