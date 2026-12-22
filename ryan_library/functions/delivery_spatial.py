"""Read-only local delivery checks for scheduled QGIS layers and reviewed flood products."""

from collections.abc import Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime
from importlib import import_module
from math import isfinite
from pathlib import Path
from typing import Any

import numpy as np
from pandas import DataFrame

from .project_criteria import Assessment, Criterion, Observation, assess_project
from .qgis_project import QgisLayerSource, local_source_path, project_layer_sources


@dataclass(frozen=True)
class LayerRequirement:
    """Exact path and EPSG. Specify a GeoPackage vector layer or a TIFF band."""

    layer_id: str
    source: Path
    epsg: int
    table: str | None = None
    band: int = 1
    in_project: bool = True


def _dataset_epsg(item: LayerRequirement) -> int | None:
    if item.table:
        fiona = import_module("fiona")
        if item.source.suffix.lower() != ".gpkg" or item.table not in fiona.listlayers(item.source):
            msg = "Missing GeoPackage table"
            raise ValueError(msg)
        with fiona.open(item.source, layer=item.table) as layer:
            return layer.crs.to_epsg() if layer.crs else None
    if item.source.suffix.lower() not in {".tif", ".tiff"}:
        msg = "Unsupported raster format"
        raise ValueError(msg)
    with import_module("rasterio").open(item.source) as raster:
        if item.band not in raster.indexes:
            msg = "Missing raster band"
            raise ValueError(msg)
        return raster.crs.to_epsg() if raster.crs else None


def _layer_issues(project: Path, item: LayerRequirement, layers: list[QgisLayerSource]) -> list[str]:
    if not item.in_project:
        return ["Unexpected project reference"] if layers else []
    if len(layers) != 1:
        return ["Missing or duplicate project ID"]
    layer = layers[0]
    issues: list[str] = []
    path = local_source_path(project, layer.uri, provider=layer.provider)
    if path is None or path.absolute() != item.source.absolute():
        issues.append("Source path mismatch")
    options = layer.uri.split("|")[1:]
    if item.table:
        if layer.provider != "ogr" or options != [f"layername={item.table}"]:
            issues.append("Unverified provider or sublayer")
    elif layer.provider != "gdal" or options:
        issues.append("Unverified raster provider or URI")
    return issues


def gis_delivery_table(project: Path, expected: Sequence[LayerRequirement]) -> DataFrame:
    """Check QGS/QGZ references against authorised paths only, plus scheduled standalone data.

    Never open an unplanned URI. Native rendering, transform suitability, renderer
    band choices, project attachments and vertical references need separate review.
    """
    schedule = {item.layer_id: item for item in expected}
    if not schedule or len(expected) != len(schedule) or any(not key.strip() for key in schedule):
        msg = "Supply unique nonempty layer IDs"
        raise ValueError(msg)
    layers: dict[str, list[QgisLayerSource]] = {}
    for layer in project_layer_sources(project):
        layers.setdefault(layer.layer_id, []).append(layer)
    rows: list[dict[str, object]] = []
    for key in sorted(schedule.keys() | layers.keys()):
        item = schedule.get(key)
        issues = _layer_issues(project, item, layers.get(key, [])) if item else ["Unplanned layer"]
        epsg = None
        if item:
            try:
                epsg = _dataset_epsg(item)
                if not epsg or epsg != item.epsg:
                    issues.append("Missing or unexpected CRS")
            except (ValueError, OSError, RuntimeError) as error:
                issues.append(f"Unreadable source or missing table/band ({type(error).__name__})")
        rows.append(
            {
                "project": project.name,
                "layer_id": key or None,
                "locator": str(item.source) if item else None,
                "component": (item.table or f"Band {item.band}") if item else None,
                "expected_epsg": item.epsg if item else None,
                "observed_epsg": epsg,
                "review_status": "Hold" if issues else "Matched",
                "reason": "; ".join(issues) or None,
            }
        )
    return DataFrame(rows, dtype=object)


@dataclass(frozen=True)
class AffluxControl:
    """Independent zero-based cell expectation. None means NoData in that product."""

    row: int
    column: int
    rise_m: float | None
    transition: int | None = None


def _aligned(first: Any, other: Any) -> None:
    if (
        not first.crs
        or not first.crs.is_projected
        or first.count != 1
        or other.count != 1
        or (first.shape, first.transform, first.crs) != (other.shape, other.transform, other.crs)
    ):
        msg = "Expected aligned single-band grids with the same projected CRS"
        raise ValueError(msg)


def _sample(grid: Any, point: AffluxControl) -> float | None:
    window = ((point.row, point.row + 1), (point.column, point.column + 1))
    value = float(grid.read(1, window=window)[0, 0])
    if not grid.read_masks(1, window=window)[0, 0] or value == grid.nodata:
        return None
    if not isfinite(value):
        msg = "Nonfinite unmasked sample"
        raise ValueError(msg)
    return value


def assess_depth_speed(
    depth: Path,
    speed: Path,
    criterion: Criterion,
    *,
    event: str,
    instant: str,
    cells: Mapping[str, tuple[int, int]],
) -> Assessment:
    """Evaluate depth times speed in m²/s for labelled zero-based (row, column) controls.

    Require raw single-band grids tagged with the exact event, offset-aware
    ISO instant and units. Supply a versioned rule and a complete case map.
    Neither independently maximised grids nor display-filtered data are valid
    inputs. The caller must establish source provenance before sampling.
    """
    if criterion.metric != "depth times speed" or criterion.unit != "m2/s" or criterion.limit < 0:
        msg = "Expected a nonnegative depth times speed criterion in m2/s"
        raise ValueError(msg)
    if not event.strip() or datetime.fromisoformat(instant).utcoffset() is None:
        msg = "Supply an event and an ISO timestamp with a UTC offset"
        raise ValueError(msg)
    if set(criterion.cases) != set(cells):
        msg = "Cell labels must match the complete criterion schedule"
        raise ValueError(msg)
    rio = import_module("rasterio")
    observations: list[Observation] = []
    with rio.open(depth) as d, rio.open(speed) as v:
        _aligned(d, v)
        for grid, unit in ((d, "m"), (v, "m/s")):
            tags = grid.tags()
            if (tags.get("event"), tags.get("instant"), tags.get("units")) != (event, instant, unit):
                msg = f"Expected matching event, instant and units ({unit}) in {grid.name}"
                raise ValueError(msg)
            if grid.scales != (1.0,) or grid.offsets != (0.0,) or grid.units[0] not in (None, unit):
                msg = f"Expected unscaled physical samples in {unit}"
                raise ValueError(msg)

        for case in criterion.cases:
            row, column = cells[case]
            if type(row) is not int or type(column) is not int or not (0 <= row < d.height and 0 <= column < d.width):
                msg = f"Invalid cell for {case}"
                raise ValueError(msg)
            point = AffluxControl(row, column, None)
            h, u = _sample(d, point), _sample(v, point)
            if (h is not None and h < 0) or (u is not None and u < 0):
                msg = f"Negative depth or speed at {case}"
                raise ValueError(msg)
            observations.append(
                Observation(
                    asset=criterion.asset,
                    metric=criterion.metric,
                    case=case,
                    unit=criterion.unit,
                    value=None if h is None or u is None else h * u,
                    source=f"{event} {instant} [{row},{column}] depth={depth} ({h} m) speed={speed} ({u} m/s)",
                )
            )
    return assess_project([criterion], observations)[0]


def afflux_table(
    difference: Path, transitions: Path, controls: Sequence[AffluxControl], *, tolerance_m: float
) -> DataFrame:
    """Compare signed metre differences and separate validity codes to independent controls."""
    if (
        not controls
        or len({(p.row, p.column) for p in controls}) != len(controls)
        or not isfinite(tolerance_m)
        or tolerance_m < 0
    ):
        msg = "Expected unique controls and a finite nonnegative metre tolerance"
        raise ValueError(msg)
    rio = import_module("rasterio")
    rows: list[dict[str, object]] = []
    with rio.open(difference) as levels, rio.open(transitions) as codes:
        _aligned(levels, codes)
        for point in controls:
            target = point.rise_m
            if (
                not 0 <= point.row < levels.height
                or not 0 <= point.column < levels.width
                or point.transition not in {None, -99, 99}
                or (target is not None and (point.transition is not None or not isfinite(target)))
            ):
                msg = "Invalid control position, level or transition"
                raise ValueError(msg)
            rise = _sample(levels, point)
            code = _sample(codes, point)
            ok = rise == target if rise is None or target is None else abs(rise - target) <= tolerance_m
            rows.append(
                {
                    "locator": str(difference),
                    "evidence_ref": str(transitions),
                    "grid_row": point.row,
                    "grid_column": point.column,
                    "expected_rise_m": target,
                    "rise_m": rise,
                    "tolerance_m": tolerance_m,
                    "expected_code": point.transition,
                    "transition": code,
                    "review_status": "Matched" if ok and code == point.transition else "Hold",
                }
            )
    return DataFrame(rows, dtype=object)


def _geometries(path: Path, crs: Any) -> list[Any]:
    fiona = import_module("fiona")
    shape = import_module("shapely.geometry").shape
    if len(fiona.listlayers(path)) != 1:
        msg = "Supply one polygon layer"
        raise ValueError(msg)
    with fiona.open(path) as layer:
        if not layer.crs or crs != import_module("rasterio").crs.CRS.from_wkt(layer.crs.to_wkt()):
            msg = "Polygon CRS mismatch"
            raise ValueError(msg)
        polygons: list[Any] = []
        for feature in layer:
            geometry = shape(feature.geometry)
            if (
                geometry.geom_type not in {"Polygon", "MultiPolygon"}
                or geometry.is_empty
                or not geometry.is_valid
                or feature.properties.get("value") != 1
            ):
                msg = "Expected valid flooded polygons with value 1"
                raise ValueError(msg)
            polygons.append(geometry)
    return polygons


def extent_table(
    depth: Path,
    mask: Path,
    polygons: Path,
    *,
    cutoff_m: float,
    expected_area_m2: float,
    tolerance_m2: float,
    sieved: bool = False,
) -> DataFrame:
    """Check binary extent against depth coverage, polygon centres and independently expected area.

    Use sieved=True only for a reviewed filtered extent. Report changed cell count
    relative to the raw threshold independently of polygon agreement.
    """
    if not all(isfinite(x) and x >= 0 for x in (cutoff_m, expected_area_m2, tolerance_m2)):
        msg = "Expected nonnegative finite cutoff, area and tolerance"
        raise ValueError(msg)
    with ExitStack() as stack:
        rio = import_module("rasterio")
        source = stack.enter_context(rio.open(depth))
        extent = stack.enter_context(rio.open(mask))
        _aligned(source, extent)
        if source.transform.b or source.transform.d or source.transform.a <= 0 or source.transform.e >= 0:
            msg = "Expected a north-up extent"
            raise ValueError(msg)
        if source.crs.linear_units_factor[1] != 1 or extent.nodata not in (0, None):
            msg = "Expected projected metres and a binary extent with zero or no NoData sentinel"
            raise ValueError(msg)
        shapes = _geometries(polygons, source.crs)
        counts = _extent_counts(source, extent, shapes, cutoff_m)
        cell_area = abs(source.transform.determinant)
    area = counts["flooded_cells"] * cell_area
    polygon_area = sum(p.area for p in shapes)
    ok = (
        not counts["invalid_cells"]
        and not counts["polygon_mismatches"]
        and (sieved or not counts["changed_cells"])
        and abs(area - polygon_area) <= tolerance_m2
        and abs(area - expected_area_m2) <= tolerance_m2
    )
    return DataFrame(
        [
            {
                "locator": str(depth),
                "mask_file": str(mask),
                "polygon_file": str(polygons),
                "cutoff_m": cutoff_m,
                "sieved": sieved,
                **counts,
                "raw_m2": counts["raw_cells"] * cell_area,
                "final_m2": area,
                "polygon_m2": polygon_area,
                "expected_area_m2": expected_area_m2,
                "tolerance_m2": tolerance_m2,
                "review_status": "Matched" if ok else "Hold",
            }
        ],
        dtype=object,
    )


def _extent_counts(source: Any, extent: Any, shapes: list[Any], cutoff: float) -> dict[str, int]:
    rasterize = import_module("rasterio.features").rasterize
    counts = dict.fromkeys(["raw_cells", "flooded_cells", "invalid_cells", "changed_cells", "polygon_mismatches"], 0)
    index = import_module("shapely").STRtree(shapes)
    box = import_module("shapely").box
    for _, window in source.block_windows(1):
        data = source.read(1, window=window)
        valid = (source.read_masks(1, window=window) != 0) & np.isfinite(data) & (data != source.nodata)
        wet = valid & (data >= cutoff)
        values = extent.read(1, window=window)
        flooded = values == 1
        invalid = ((values != 0) & ~flooded) | (flooded & (~valid | (extent.read_masks(1, window=window) == 0)))
        local = [shapes[i] for i in index.query(box(*source.window_bounds(window)))]
        vector = (
            rasterize(local, out_shape=data.shape, transform=source.window_transform(window))
            if local
            else np.zeros_like(values)
        )
        counts["raw_cells"] += int(np.count_nonzero(wet))
        counts["flooded_cells"] += int(np.count_nonzero(flooded))
        counts["invalid_cells"] += int(np.count_nonzero(invalid))
        counts["changed_cells"] += int(np.count_nonzero(wet != flooded))
        counts["polygon_mismatches"] += int(np.count_nonzero(vector != flooded))
    return counts
