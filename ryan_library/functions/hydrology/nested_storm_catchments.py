"""Resolve nominated TUFLOW active footprints into point-rainfall catchments."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from typing import Any

import fiona
import numpy as np
from numpy.typing import NDArray
from pyproj import CRS, Transformer
from shapely import transform
from shapely.geometry import MultiPolygon, Polygon, mapping, shape
from shapely.ops import unary_union

from .spatial_ifd import SUPPORTED_GRID_CRS

TOKEN = re.compile(r"[A-Za-z0-9_]{1,80}")
_RESERVED = re.compile(r"(?:BC_DBASE|CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class CatchmentInput:
    path: Path
    layer: str | None = None
    catchment_id: str | None = None
    group_by: str | None = None
    code_field: str = "Code"
    accept_mixed_codes: bool = False


@dataclass(frozen=True, slots=True)
class Catchment:
    identity: str
    path: Path
    layer: str
    source_crs: str
    projection: str
    request_crs: str
    longitude: float
    latitude: float
    area_km2: float
    geometry: Polygon | MultiPolygon
    warnings: tuple[str, ...]


def discover_catchments(
    inputs: Sequence[CatchmentInput], directories: Sequence[Path], patterns: Sequence[str], *, recursive: bool
) -> tuple[CatchmentInput, ...]:
    """Deterministic explicit and discovered file/layer inputs."""
    rows = list(inputs)
    seen = {row.path.absolute() for row in rows}
    for directory in directories:
        if not directory.is_dir():
            msg = f"Catchment directory not found: {directory}"
            raise ValueError(msg)
        for pattern in patterns:
            matches = directory.rglob(pattern) if recursive else directory.glob(pattern)
            for path in sorted(matches):
                if path.is_file() and path.absolute() not in seen:
                    seen.add(path.absolute())
                    rows.append(CatchmentInput(path.absolute()))
    if not rows:
        msg = "No catchment files selected"
        raise ValueError(msg)
    return tuple(rows)


def _polygon(geometry: Any, context: str) -> Polygon | MultiPolygon:
    if not isinstance(geometry, (Polygon, MultiPolygon)) or geometry.is_empty or not geometry.is_valid:
        msg = f"{context}: expected valid nonempty polygon geometry"
        raise ValueError(msg)
    return geometry


def _project_footprint(
    geometry: Polygon | MultiPolygon, transformer: Transformer, context: str
) -> Polygon | MultiPolygon:
    def project_coordinates(coordinates: NDArray[np.float64]) -> NDArray[np.float64]:
        return np.asarray(transformer.transform(*coordinates.T), dtype=np.float64).T

    # Transform each part with its own dimensionality so mixed XY and XYZ
    # footprints do not pass synthetic NaN elevations to PROJ.
    if isinstance(geometry, MultiPolygon):
        projected = MultiPolygon(
            [transform(part, project_coordinates, include_z=part.has_z) for part in geometry.geoms]
        )
    else:
        projected = transform(geometry, project_coordinates, include_z=geometry.has_z)
    return _polygon(projected, context)


def read_catchments(inputs: Sequence[CatchmentInput], *, request_crs: str) -> tuple[Catchment, ...]:  # noqa: C901
    """Dissolve before area and centroid in a local equal-area projection."""
    if request_crs not in SUPPORTED_GRID_CRS:
        msg = "Explicit ARR request CRS must be EPSG:4326 or EPSG:4283"
        raise ValueError(msg)
    output: list[Catchment] = []
    used: set[str] = set()
    for row in inputs:
        path = row.path.absolute()
        if path.suffix.lower() not in {".gpkg", ".shp"} or not path.is_file():
            msg = f"Expected existing GeoPackage or Shapefile: {path}"
            raise ValueError(msg)
        layers = fiona.listlayers(path)
        layer = row.layer
        if layer is None:
            if len(layers) != 1:
                msg = f"{path}: ambiguous layer selection: {layers}"
                raise ValueError(msg)
            layer = layers[0]
        if layer not in layers:
            msg = f"{path}: layer {layer!r} does not exist"
            raise ValueError(msg)
        groups: dict[str, list[Polygon | MultiPolygon]] = {}
        excluded = False
        with fiona.open(path, layer=layer) as source:
            if not source.crs_wkt:
                msg = f"{path}:{layer}: missing CRS"
                raise ValueError(msg)
            crs = CRS.from_wkt(source.crs_wkt)
            if not (crs.is_projected or crs.is_geographic):
                msg = f"{path}:{layer}: unsupported non-horizontal CRS"
                raise ValueError(msg)
            fields = source.schema["properties"]
            if row.code_field not in fields or (row.group_by is not None and row.group_by not in fields):
                msg = f"{path}:{layer}: missing code/group field"
                raise ValueError(msg)
            for feature in source:
                properties = feature.properties
                geometry = _polygon(shape(feature.geometry) if feature.geometry is not None else None, str(path))
                code = properties[row.code_field]
                if code != 1:
                    excluded = True
                    continue
                group = properties[row.group_by] if row.group_by else None
                if row.group_by and (group is None or not str(group).strip()):
                    msg = f"{path}:{layer}: missing group identifier"
                    raise ValueError(msg)
                name = row.catchment_id or path.stem
                if row.group_by:
                    name = f"{name}_{group}"
                groups.setdefault(name, []).append(geometry)
        if excluded and not row.accept_mixed_codes:
            msg = f"{path}:{layer}: non-active Code values; explicitly accept active-only selection"
            raise ValueError(msg)
        if not groups:
            msg = f"{path}:{layer}: no active Code == 1 polygons"
            raise ValueError(msg)
        for name, polygons in sorted(groups.items()):
            if TOKEN.fullmatch(name) is None or _RESERVED.fullmatch(name) or name.casefold() in used:
                msg = f"Unsafe or duplicate catchment ID: {name!r}; specify a unique ASCII identifier"
                raise ValueError(msg)
            used.add(name.casefold())
            dissolved = _polygon(unary_union(polygons), name)
            # A representative point sets the projection origin only, never the rainfall request point.
            to_wgs = Transformer.from_crs(crs, "EPSG:4326", always_xy=True, allow_ballpark=False)
            reference = dissolved.representative_point()
            lon0, lat0 = to_wgs.transform(reference.x, reference.y, errcheck=True)
            local = CRS.from_proj4(f"+proj=laea +lat_0={lat0} +lon_0={lon0} +datum=WGS84 +units=m +no_defs")
            # Densify long source edges before nonlinear reprojection.
            segment = 0.001 if crs.is_geographic else 1000 / crs.axis_info[0].unit_conversion_factor
            densified = dissolved.segmentize(segment)
            forward = Transformer.from_crs(crs, local, always_xy=True, allow_ballpark=False)
            projected = _project_footprint(densified, forward, name)
            centroid = projected.centroid
            area = projected.area / 1e6
            backward = Transformer.from_crs(local, request_crs, always_xy=True, allow_ballpark=False)
            longitude, latitude = backward.transform(centroid.x, centroid.y, errcheck=True)
            if not all(isfinite(v) for v in (area, longitude, latitude)) or area <= 0:
                msg = f"{name}: invalid transformed area or centroid"
                raise ValueError(msg)
            warnings = ["Active 2d_code footprint is not necessarily the hydrological catchment"]
            if excluded:
                warnings.append("Explicit active-only selection excluded non-active Code values")
            if not projected.covers(centroid):
                warnings.append("True geometric centroid is outside active footprint")
            # Transform the footprint directly. Round-tripping through LAEA can
            # move a grid-aligned edge into a neighbouring missing cell.
            if crs.equals(CRS(request_crs), ignore_axis_order=True):
                geom = dissolved
            else:
                direct = Transformer.from_crs(crs, request_crs, always_xy=True, allow_ballpark=False)
                geom = _project_footprint(densified, direct, name)
            output.append(
                Catchment(
                    name,
                    path,
                    layer,
                    crs.to_string(),
                    local.to_string(),
                    request_crs,
                    longitude,
                    latitude,
                    area,
                    geom,
                    tuple(warnings),
                )
            )
    return tuple(output)


def write_inventory_gpkg(path: Path, catchments: Sequence[Catchment], areas: dict[str, float]) -> None:
    """Write dissolved footprints and adopted area in a new GeoPackage."""
    if path.exists():
        raise FileExistsError(path)
    with fiona.open(
        path,
        "w",
        driver="GPKG",
        layer="catchments",
        crs=catchments[0].request_crs,
        schema={
            "geometry": "MultiPolygon",
            "properties": {
                "catchment": "str",
                "area_km2": "float",
                "arf_km2": "float",
                "longitude": "float",
                "latitude": "float",
            },
        },
    ) as target:
        for c in catchments:
            geom = c.geometry if isinstance(c.geometry, MultiPolygon) else MultiPolygon([c.geometry])
            target.write(
                {
                    "geometry": mapping(geom),
                    "properties": {
                        "catchment": c.identity,
                        "area_km2": c.area_km2,
                        "arf_km2": areas[c.identity],
                        "longitude": c.longitude,
                        "latitude": c.latitude,
                    },
                }
            )
