"""Review verified sampling points against explicitly nominated local region polygons."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from typing import Any, cast

from ryan_core.functions.file_verification import sha256_file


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
    from shapely import transform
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
    step = 0.01 if source.is_geographic else 1000 / source.axis_info[0].unit_conversion_factor
    origin = Point(*project.transform(x, y, errcheck=True))

    def transform_xy(coords: Any) -> Any:
        result = coords.copy()
        result[:, 0], result[:, 1] = project.transform(coords[:, 0], coords[:, 1], errcheck=True)
        return result

    rows: list[RegionDistance] = []
    for name, polygon in polygons.items():
        edge = polygon.boundary
        km = 0.0 if edge.intersects(point) else transform(edge.segmentize(step), transform_xy).distance(origin) / 1000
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


def review_regions(curves: dict[str, dict[str, object]], layers: Sequence[RegionLayer]) -> tuple[RegionReview, ...]:
    """Report geographical context separately from provider choices and generated factors."""
    results: list[RegionReview] = []
    for layer in layers:
        digest = None
        try:
            crs, polygons = _read(layer)
            digest = sha256_file(layer.path)
        except Exception as exc:  # noqa: BLE001 - optional GDAL/GEOS diagnostics must not discard a model audit.
            results.extend(RegionReview(key, layer.purpose, "unavailable", (), str(exc), layer, None) for key in curves)
            continue
        cache: dict[tuple[object, ...], tuple[str, tuple[RegionDistance, ...]]] = {}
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
                results.append(RegionReview(key, layer.purpose, status, rows, detail, layer, digest, provider))
            except Exception as exc:  # noqa: BLE001 - isolate projection and input failures by site.
                results.append(RegionReview(key, layer.purpose, "unavailable", (), str(exc), layer, digest))
    return tuple(results)
