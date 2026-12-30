"""Review verified sampling points against explicitly nominated local region polygons."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from typing import Any, cast

from ryan_core.functions.file_verification import sha256_file

from .rainfall_footprints import FootprintReview, measure_footprint, read_footprints, segment_step, transform_geometry


@dataclass(frozen=True, slots=True)
class RegionLayer:
    """One local reference layer, e.g. PointTP, ARFParams or ClimateChange."""

    purpose: str
    path: Path
    layer: str
    field: str


@dataclass(frozen=True, slots=True)
class RegionDistance:
    name: str
    distance_km: float
    covers: bool


@dataclass(frozen=True, slots=True)
class RegionReview:
    curve_id: str
    purpose: str
    status: str
    regions: tuple[RegionDistance, ...]
    detail: str
    source: RegionLayer
    sha256: str | None
    provider_region: str | None = None
    footprint: FootprintReview | None = None
    footprint_diagnostic: str | None = None


def _read(layer: RegionLayer) -> tuple[str, dict[str, Any]]:
    import fiona
    from shapely.geometry import shape
    from shapely.ops import unary_union

    if not layer.path.is_file() or layer.path.suffix.lower() not in (".gpkg", ".geojson"):
        msg = "Select a local GeoPackage or GeoJSON polygon file"
        raise ValueError(msg)
    groups: dict[str, list[Any]] = defaultdict(list)
    with fiona.open(layer.path, layer=layer.layer) as data:
        if not data.crs_wkt or layer.field not in data.schema["properties"]:
            msg = "Missing layer CRS or region name field"
            raise ValueError(msg)
        crs = data.crs_wkt
        for feature in data:
            name = feature.properties[layer.field]
            if not isinstance(name, str) or not name.strip() or feature.geometry is None:
                msg = "Missing region name or geometry"
                raise ValueError(msg)
            geom = shape(feature.geometry.__geo_interface__)
            if geom.geom_type not in ("Polygon", "MultiPolygon") or geom.is_empty or not geom.is_valid:
                msg = f"Invalid region polygon for {name}"
                raise ValueError(msg)
            groups[name.strip()].append(geom)
    if not groups:
        msg = "Empty region layer"
        raise ValueError(msg)
    return crs, {name: unary_union(parts) for name, parts in groups.items()}


def _measure(location: dict[str, Any], crs: str, polygons: dict[str, Any]) -> tuple[str, tuple[RegionDistance, ...]]:
    from pyproj import CRS, Transformer
    from shapely.geometry import Point

    lon, lat = location["longitude"], location["latitude"]
    source = CRS.from_wkt(crs)
    x, y = Transformer.from_crs(location["crs"], source, always_xy=True, allow_ballpark=False).transform(
        lon, lat, errcheck=True
    )
    point = Point(x, y)
    lng, phi = Transformer.from_crs(location["crs"], "EPSG:4326", always_xy=True, allow_ballpark=False).transform(
        lon, lat, errcheck=True
    )
    local = CRS.from_proj4(f"+proj=aeqd +lat_0={phi} +lon_0={lng} +datum=WGS84 +units=m")
    project = Transformer.from_crs(source, local, always_xy=True, allow_ballpark=False)
    # Densify before projection so sparse polygon chords do not shortcut long borders.
    step = segment_step(source)
    origin = Point(*project.transform(x, y, errcheck=True))

    rows: list[RegionDistance] = []
    for name, polygon in polygons.items():
        edge = polygon.boundary
        km = (
            0.0
            if edge.intersects(point)
            else transform_geometry(edge.segmentize(step), project).distance(origin) / 1000
        )
        if not isfinite(km):
            msg = f"Cannot measure distance to {name}"
            raise ValueError(msg)
        rows.append(RegionDistance(name, km, polygon.covers(point)))
    inside = [item for item in rows if item.covers]
    status = "outside"
    if inside:
        status = (
            "boundary" if any(item.distance_km == 0 for item in inside) else "overlap" if len(inside) > 1 else "inside"
        )
    return status, tuple(sorted(rows, key=lambda item: (item.distance_km, item.name)))


def _summary(status: str, rows: tuple[RegionDistance, ...], provider: str | None) -> str:
    covering = [row.name for row in rows if row.covers]
    details = [f"{status} {', '.join(covering) or 'mapped regions'}"]
    if provider:
        details.append(f"provider reported {provider}" + (" (check mismatch)" if provider not in covering else ""))
    # Keep ties at either of the first two distinct distances.
    distances = sorted({round(row.distance_km, 3) for row in rows})[:2]
    details.extend(
        f"{row.name} boundary {row.distance_km:.3f} km"
        for row in rows
        if row.covers or round(row.distance_km, 3) in distances
    )
    return " | ".join(details)


class _CatchmentIndex:
    """Resolve only the recorded footprint in the original sampling datum."""

    def __init__(self, path: Path | None) -> None:
        self.path = path
        self.error: str | None = None
        self.entries: dict[tuple[str, str], tuple[str, Any]] = {}
        if path is not None:
            try:
                self.entries = read_footprints(path)
            except Exception as exc:  # noqa: BLE001 - retain the independent point review.
                self.error = str(exc)

    def overlay(
        self, location: dict[str, Any], crs: str, polygons: dict[str, Any]
    ) -> tuple[FootprintReview | None, str | None]:
        if self.path is None or self.error is not None:
            return None, self.error
        identity = str(location["crs"]), str(location.get("geometry_sha256"))
        if identity not in self.entries:
            return None, "No matching catchment geometry SHA-256 and CRS in the supplied inventory"
        name, geometry = self.entries[identity]
        try:
            return measure_footprint(name, geometry, identity[0], crs, polygons), None
        except Exception as exc:  # noqa: BLE001 - retain the independent point review.
            return None, str(exc)


def review_regions(
    curves: dict[str, dict[str, object]], layers: Sequence[RegionLayer], catchment_inventory: Path | None = None
) -> tuple[RegionReview, ...]:
    """Report geographical context separately from provider choices and generated factors."""
    results: list[RegionReview] = []
    inventory = _CatchmentIndex(catchment_inventory)
    for layer in layers:
        digest = None
        try:
            crs, polygons = _read(layer)
            digest = sha256_file(layer.path)
        except Exception as exc:  # noqa: BLE001 - optional GDAL/GEOS diagnostics must not discard a model audit.
            results.extend(RegionReview(key, layer.purpose, "unavailable", (), str(exc), layer, None) for key in curves)
            continue
        cache: dict[tuple[object, ...], tuple[str, tuple[RegionDistance, ...]]] = {}
        overlays: dict[tuple[object, ...], tuple[FootprintReview | None, str | None]] = {}
        for key, curve in curves.items():
            try:
                location = cast("dict[str, Any] | None", curve.get("location"))
                if not location:
                    msg = "No verified sampling location and CRS"
                    raise ValueError(msg)
                identity = (location["longitude"], location["latitude"], location["crs"])
                if identity not in cache:
                    cache[identity] = _measure(location, crs, polygons)
                status, rows = cache[identity]
                labels = dict(cast("list[tuple[str, str]]", curve.get("region_labels", [])))
                provider = labels.get(layer.purpose)
                detail = _summary(status, rows, provider)
                footprint_id = location["crs"], str(location.get("geometry_sha256"))
                if footprint_id not in overlays:
                    overlays[footprint_id] = inventory.overlay(location, crs, polygons)
                footprint, reason = overlays[footprint_id]
                if footprint is not None:
                    detail += f" | {footprint.detail}"
                elif reason:
                    detail += f" | Catchment review unavailable: {reason}"
                results.append(
                    RegionReview(key, layer.purpose, status, rows, detail, layer, digest, provider, footprint, reason)
                )
            except Exception as exc:  # noqa: BLE001 - isolate projection and input failures by site.
                results.append(RegionReview(key, layer.purpose, "unavailable", (), str(exc), layer, digest))
    return tuple(results)
