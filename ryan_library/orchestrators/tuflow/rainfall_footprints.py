"""Measure nominated catchment footprints against local rainfall reference regions."""

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
from math import isfinite
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from pyproj import CRS, Transformer


@dataclass(frozen=True, slots=True)
class RegionShare:
    name: str
    area_km2: float
    percent: float


@dataclass(frozen=True, slots=True)
class FootprintReview:
    name: str
    status: Literal["inside", "crossing", "overlap", "partial", "outside", "touching"]
    detail: str
    shares: tuple[RegionShare, ...]
    touches: tuple[str, ...]
    overlap_percent: float
    uncovered_percent: float


def _validate(geometry: Any, name: str) -> None:
    if geometry.geom_type not in ("Polygon", "MultiPolygon") or geometry.is_empty or not geometry.is_valid:
        msg = f"Invalid catchment geometry for {name}"
        raise ValueError(msg)


def read_footprints(path: Path) -> dict[tuple[str, str], tuple[str, Any]]:
    """Index standard catchment inventory geometries by their generation CRS and WKB hash."""
    import fiona
    from pyproj import CRS
    from shapely.geometry import MultiPolygon, shape

    if path.suffix.lower() != ".gpkg" or not path.is_file():
        msg = "Select a local catchment inventory GeoPackage"
        raise ValueError(msg)
    footprints: dict[tuple[str, str], tuple[str, Any]] = {}
    names: set[str] = set()
    with fiona.open(path, layer="catchments") as data:
        if not data.crs_wkt or "catchment" not in data.schema["properties"]:
            msg = "Catchment inventory requires a CRS and the catchment field"
            raise ValueError(msg)
        epsg = CRS.from_wkt(data.crs_wkt).to_epsg()
        if epsg not in (4283, 4326):
            msg = "Catchment inventory must use EPSG:4283 or EPSG:4326"
            raise ValueError(msg)
        crs = f"EPSG:{epsg}"
        for feature in data:
            name = feature.properties["catchment"]
            if not isinstance(name, str) or not name.strip() or feature.geometry is None:
                msg = "Catchment inventory contains an unnamed catchment or missing geometry"
                raise ValueError(msg)
            geometry = shape(feature.geometry.__geo_interface__)
            _validate(geometry, name)
            if name.casefold() in names:
                msg = f"Duplicate inventory catchment name: {name}"
                raise ValueError(msg)
            names.add(name.casefold())
            variants = [geometry]
            # The inventory writer promotes generation Polygons to one-part MultiPolygons.
            if isinstance(geometry, MultiPolygon) and len(geometry.geoms) == 1:
                variants.append(geometry.geoms[0])
            for variant in variants:
                key = crs, sha256(variant.wkb).hexdigest()
                if key in footprints:
                    msg = f"Duplicate inventory geometry for {name} and {footprints[key][0]}"
                    raise ValueError(msg)
                footprints[key] = name, geometry
    return footprints


def segment_step(crs: CRS) -> float:
    """Return the boundary densification step in source CRS units."""
    return 0.01 if crs.is_geographic else 1000 / crs.axis_info[0].unit_conversion_factor


def transform_geometry(geometry: Any, transformer: Transformer) -> Any:
    """Transform polygon coordinates, failing on invalid projected values."""
    from shapely import transform

    def transform_xy(coords: Any) -> Any:
        result = coords.copy()
        result[:, 0], result[:, 1] = transformer.transform(coords[:, 0], coords[:, 1], errcheck=True)
        return result

    return transform(geometry, transform_xy)


def measure_footprint(name: str, geometry: Any, crs: str, region_wkt: str, polygons: dict[str, Any]) -> FootprintReview:
    """Overlay in the region CRS and measure the resulting pieces in local equal-area metres."""
    from pyproj import CRS, Transformer
    from shapely.geometry import GeometryCollection

    source = CRS(crs)
    region_crs = CRS.from_wkt(region_wkt)
    if not source.equals(region_crs, ignore_axis_order=True):
        to_regions = Transformer.from_crs(source, region_crs, always_xy=True, allow_ballpark=False)
        geometry = transform_geometry(geometry.segmentize(segment_step(source)), to_regions)
    _validate(geometry, name)
    centre = geometry.representative_point()
    lon, lat = Transformer.from_crs(region_crs, "EPSG:4326", always_xy=True, allow_ballpark=False).transform(
        centre.x, centre.y, errcheck=True
    )
    local = CRS.from_proj4(f"+proj=laea +lat_0={lat} +lon_0={lon} +datum=WGS84 +units=m")
    project = Transformer.from_crs(region_crs, local, always_xy=True, allow_ballpark=False)
    step = segment_step(region_crs)

    def area_km2(piece: Any) -> float:
        return float(transform_geometry(piece.segmentize(step), project).area) / 1e6 if piece.area > 0 else 0.0

    total = area_km2(geometry)
    if not isfinite(total) or total <= 0:
        msg = f"Cannot measure the area of {name}"
        raise ValueError(msg)

    def percentage(area: float) -> float:
        if not isfinite(area):
            msg = f"Cannot measure the region overlap with {name}"
            raise ValueError(msg)
        return min(100.0, 100.0 * area / total)

    covered: Any = GeometryCollection()
    overlap: Any = GeometryCollection()
    shares: list[RegionShare] = []
    touches: list[str] = []
    fully_covering = 0
    for region, polygon in sorted(polygons.items()):
        piece = geometry.intersection(polygon)
        if piece.is_empty:
            continue
        if piece.area == 0:
            touches.append(region)
            continue
        full = piece.equals(geometry)
        area = total if full else area_km2(piece)
        shares.append(RegionShare(region, area, percentage(area)))
        fully_covering += int(full)
        overlap = overlap.union(covered.intersection(piece))
        covered = covered.union(piece)

    overlap_percent = 100.0 if overlap.equals(geometry) else percentage(area_km2(overlap))
    uncovered_percent = percentage(area_km2(geometry.difference(covered)))
    return _review(name, shares, touches, fully_covering, overlap_percent, uncovered_percent)


def _review(
    name: str,
    shares: list[RegionShare],
    touches: list[str],
    fully_covering: int,
    overlap_percent: float,
    uncovered_percent: float,
) -> FootprintReview:
    status: Literal["inside", "crossing", "overlap", "partial", "outside", "touching"]
    if len(shares) > 1:
        status = "overlap" if fully_covering == len(shares) else "crossing"
    elif shares:
        status = "partial" if uncovered_percent > 0 else "inside"
    else:
        status = "touching" if touches else "outside"
    shares.sort(key=lambda row: (-row.percent, row.name))
    details = [f"{name} footprint {status}"]
    details.extend(f"{item.name} {item.percent:.3f}% ({item.area_km2:.3f} km²)" for item in shares)
    if touches:
        details.append(f"touches {', '.join(touches)}")
    if overlap_percent:
        details.append(f"{overlap_percent:.3f}% covered by multiple regions")
    if uncovered_percent:
        details.append(f"{uncovered_percent:.3f}% uncovered")
    return FootprintReview(
        name, status, " | ".join(details), tuple(shares), tuple(touches), overlap_percent, uncovered_percent
    )
