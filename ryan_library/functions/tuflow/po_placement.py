"""Place TUFLOW flow PO sections from signed vectors and reporting extents."""

from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, replace
from math import atan2, ceil, copysign, cos, degrees, floor, fsum, hypot, isfinite, pi, sin
from typing import Literal, cast

from shapely.geometry import GeometryCollection, LineString, MultiLineString, MultiPolygon, Point, Polygon
from shapely.geometry.base import BaseGeometry

from .po_vector_units import VectorQuantity

VectorSample = tuple[float, float, float]
VectorSampler = Callable[[float, float], VectorSample | None]
SupportLocator = Callable[[float, float], int | None]
Outcome = Literal["accepted", "review_required", "rejected"]


def _require_magnitude(name: str, value: float, *, allow_zero: bool = False) -> None:
    if not isfinite(value) or value < 0 or (not allow_zero and value == 0):
        bound = "nonnegative" if allow_zero else "positive"
        message = f"{name} must be finite and {bound}"
        raise ValueError(message)


@dataclass(frozen=True, slots=True)
class SamplingCriteria:
    """Explicit physical criteria and dimensionless ratios/counts.

    Distances, depth and geometry tolerance are in metres. The minimum vector
    magnitude uses the selected vector's canonical units: m/s for velocity
    or m²/s for discharge per unit width. Set min_vector_quantity to bind the
    threshold to one of those quantities; None retains the legacy convention
    of using whichever signed vector dataset is selected.
    """

    radius_m: float
    spacing_m: float
    cell_size_m: float
    min_depth_m: float
    min_vector_magnitude: float
    min_coverage: float
    min_coherence: float
    min_samples: int
    min_crossing_cells: float
    geometry_tolerance_m: float
    min_vector_quantity: VectorQuantity | None = None

    def __post_init__(self) -> None:
        if self.min_vector_quantity not in (None, "velocity", "unit_discharge"):
            msg = "min_vector_quantity must be velocity or unit_discharge"
            raise ValueError(msg)
        for name in ("radius_m", "spacing_m", "cell_size_m", "min_crossing_cells", "geometry_tolerance_m"):
            value = cast("float", getattr(self, name))
            _require_magnitude(name, value)
        for name in ("min_depth_m", "min_vector_magnitude"):
            value = cast("float", getattr(self, name))
            _require_magnitude(name, value, allow_zero=True)
        for name in ("min_coverage", "min_coherence"):
            value = cast("float", getattr(self, name))
            if not isfinite(value) or not 0 < value <= 1:
                msg = f"{name} must lie in (0, 1]"
                raise ValueError(msg)
        if type(self.min_samples) is not int or self.min_samples < 2:
            msg = "min_samples must be an integer of at least two"
            raise ValueError(msg)
        if self.spacing_m < self.cell_size_m:
            msg = "spacing_m must be at least the declared local coarse cell size"
            raise ValueError(msg)
        if self.radius_m < self.spacing_m:
            msg = "radius_m must be at least spacing_m"
            raise ValueError(msg)
        if self.geometry_tolerance_m >= self.cell_size_m:
            msg = "geometry_tolerance_m must be smaller than cell_size_m"
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class VectorSupport:
    """Sample counts and equal-area signed resultant for one station."""

    requested: int = 0
    valid: int = 0
    wet: int = 0
    contributing: int = 0
    east: float | None = None
    north: float | None = None
    mean_magnitude: float | None = None
    coherence: float | None = None

    @property
    def coverage(self) -> float | None:
        """Return the fraction of in-polygon lattice positions with usable hydraulic data."""
        return self.valid / self.requested if self.requested else None


@dataclass(frozen=True, slots=True)
class Placement:
    """Analysis of one reporting station, regardless of its suitability."""

    anchor: Point | None
    outcome: Outcome
    reason: str = ""
    warnings: tuple[str, ...] = ()
    support: VectorSupport = VectorSupport()
    bearing_deg: float | None = None
    line: LineString | None = None
    direction_arrow: LineString | None = None
    perpendicular_dot: float | None = None
    orientation_dot: float | None = None
    crossing_positions: int = 0
    crossing_valid: int = 0
    crossing_wet: int = 0
    crossing_cells: int = 0
    crossing_wet_cells: int = 0
    crossing_directional: int = 0
    crossing_reverse: int = 0
    crossing_oblique: int = 0
    crossing_net_normal_fraction: float | None = None


def _valid_point(station: BaseGeometry | None) -> bool:
    return isinstance(station, Point) and not station.is_empty and isfinite(station.x) and isfinite(station.y)


def _anchor_and_site(
    extent: BaseGeometry | None, station: BaseGeometry | None, *, polygon_only: bool
) -> tuple[Point | None, Polygon | None, str]:
    anchor = cast("Point", station) if _valid_point(station) else None
    if not polygon_only and anchor is None:
        return None, None, "invalid_station_point"
    if not isinstance(extent, Polygon | MultiPolygon) or extent.is_empty or not extent.is_valid:
        return anchor, None, "invalid_site_polygon"
    if polygon_only:
        if isinstance(extent, MultiPolygon):
            return None, None, "multipart_site_requires_explicit_station"
        centroid = extent.centroid
        anchor = centroid if extent.contains(centroid) else extent.representative_point()
        return anchor, extent, ""
    if anchor is not None:
        for part in extent.geoms if isinstance(extent, MultiPolygon) else (extent,):
            if part.contains(anchor):
                return anchor, part, ""
    return anchor, None, "station_outside_or_on_site_boundary"


def _sample_positions(site: Polygon, anchor: Point, criteria: SamplingCriteria) -> Iterator[tuple[float, float]]:
    yield anchor.x, anchor.y
    left, bottom, right, top = site.bounds
    spacing = criteria.spacing_m
    radius = criteria.radius_m
    x_start = ceil(max(-radius, left - anchor.x) / spacing)
    x_stop = floor(min(radius, right - anchor.x) / spacing)
    y_start = ceil(max(-radius, bottom - anchor.y) / spacing)
    y_stop = floor(min(radius, top - anchor.y) / spacing)
    for row in range(y_start, y_stop + 1):
        for col in range(x_start, x_stop + 1):
            if (row or col) and hypot(col * spacing, row * spacing) <= radius:
                x = anchor.x + col * spacing
                y = anchor.y + row * spacing
                if site.contains(Point(x, y)):
                    yield x, y


def _sample_support(
    site: Polygon, anchor: Point, criteria: SamplingCriteria, sample: VectorSampler, support_id: SupportLocator
) -> tuple[VectorSupport, str]:
    requested = valid = wet = 0
    anchor_reason = ""
    vectors: dict[int, tuple[float, float, float]] = {}
    for x, y in _sample_positions(site, anchor, criteria):
        requested += 1
        cell = support_id(x, y)
        value = _usable_sample(sample(x, y)) if cell is not None else None
        if cell is None or value is None:
            if requested == 1:
                anchor_reason = "station_missing_hydraulic_data"
            continue
        valid += 1
        east, north, depth = value
        if depth <= criteria.min_depth_m:
            if requested == 1:
                anchor_reason = "station_dry_or_below_wet_depth"
            continue
        wet += 1
        magnitude = hypot(east, north)
        if isfinite(magnitude) and magnitude > criteria.min_vector_magnitude:
            vectors.setdefault(cell, (east, north, magnitude))
        elif requested == 1:
            anchor_reason = "station_vector_below_minimum"
    count = len(vectors)
    support = VectorSupport(requested, valid, wet, count)
    if not vectors:
        return support, anchor_reason or "no_vectors_above_minimum"
    east = fsum(vector[0] / count for vector in vectors.values())
    north = fsum(vector[1] / count for vector in vectors.values())
    mean_magnitude = fsum(vector[2] / count for vector in vectors.values())
    coherence = min(1.0, hypot(east, north) / mean_magnitude) if mean_magnitude > 0 else None
    return replace(support, east=east, north=north, mean_magnitude=mean_magnitude, coherence=coherence), anchor_reason


def _usable_sample(value: VectorSample | None) -> VectorSample | None:
    if value is not None and all(isfinite(component) for component in value) and value[2] >= 0:
        return value
    return None


def _support_failure(support: VectorSupport, criteria: SamplingCriteria) -> str:
    coverage = support.coverage
    if coverage is None or coverage < criteria.min_coverage:
        return "insufficient_hydraulic_data_coverage"
    if not support.wet:
        return "no_wet_samples"
    if support.contributing < criteria.min_samples:
        return "insufficient_distinct_vector_samples" if support.contributing else "no_vectors_above_minimum"
    if support.coherence is None or support.coherence < criteria.min_coherence:
        return "low_directional_coherence_or_reversing_flow"
    return ""


def _line_parts(geometry: BaseGeometry) -> Iterator[LineString]:
    if isinstance(geometry, LineString):
        if not geometry.is_empty and geometry.length > 0:
            yield geometry
    elif isinstance(geometry, GeometryCollection | MultiLineString):
        for part in cast("GeometryCollection[BaseGeometry] | MultiLineString", geometry).geoms:
            yield from _line_parts(part)


def _unit_transect(
    site: Polygon, anchor: Point, *, east: float, north: float, tolerance: float
) -> tuple[LineString | None, LineString, str, tuple[str, ...]]:
    # The largest corner distance bounds the entire polygon, including concave sites.
    minx, miny, maxx, maxy = site.bounds
    reach = hypot(max(abs(minx - anchor.x), abs(maxx - anchor.x)), max(abs(miny - anchor.y), abs(maxy - anchor.y)))
    reach += tolerance
    tx, ty = north, -east
    axis = LineString([(anchor.x - reach * tx, anchor.y - reach * ty), (anchor.x + reach * tx, anchor.y + reach * ty)])
    sections = list(_line_parts(site.intersection(axis)))
    crossing = [line for line in sections if line.distance(anchor) <= tolerance]
    if len(crossing) != 1:
        return None, axis, "no_unique_connected_crossing", ()
    start, end = crossing[0].coords[0], crossing[0].coords[-1]
    if any(site.exterior.distance(Point(endpoint)) > tolerance for endpoint in (start, end)):
        return None, axis, "crossing_endpoint_hole_or_interior", ()
    delta_x, delta_y = end[0] - start[0], end[1] - start[1]
    if -delta_y * east + delta_x * north < 0:
        start, end = end, start
    section = LineString([start, end])
    if not site.covers(section) and section.difference(site.buffer(tolerance)).length > 0:
        return None, axis, "crossing_outside_site", ()
    if not all(hypot(endpoint[0] - anchor.x, endpoint[1] - anchor.y) > tolerance for endpoint in (start, end)):
        return None, axis, "station_too_close_to_reporting_boundary", ()
    warnings = ("disconnected_transect_parts_review_bypass",) if len(sections) > 1 else ()
    return section, axis, "", warnings


def check_line_orientation(line: LineString, east: float, north: float) -> tuple[float, float]:
    """Return unit-tangent/downstream and left-normal/downstream dot products."""
    start, end = line.coords[0], line.coords[-1]
    dx, dy = end[0] - start[0], end[1] - start[1]
    length, magnitude = hypot(dx, dy), hypot(east, north)
    if not isfinite(length) or not isfinite(magnitude) or length == 0 or magnitude == 0:
        msg = "A finite nonzero line and downstream vector are required"
        raise ValueError(msg)
    return (dx / length) * (east / magnitude) + (dy / length) * (north / magnitude), (-dy / length) * (
        east / magnitude
    ) + (dx / length) * (north / magnitude)


def _screen_crossing(
    line: LineString,
    criteria: SamplingCriteria,
    sample: VectorSampler,
    support_id: SupportLocator,
    result: Placement,
) -> Placement:
    length = line.length
    count = max(3, ceil(length / (criteria.cell_size_m / 2)))
    start, end = line.coords[0], line.coords[-1]
    normal_east, normal_north = (start[1] - end[1]) / length, (end[0] - start[0]) / length
    wet_flags: list[bool | None] = []
    cells: set[int] = set()
    wet_cells: set[int] = set()
    normal_components: list[float] = []
    reverse = oblique = 0
    for index in range(count):
        point = line.interpolate((index + 0.5) / count, normalized=True)
        cell = support_id(point.x, point.y)
        value = _usable_sample(sample(point.x, point.y)) if cell is not None else None
        if cell is None or value is None:
            wet_flags.append(None)
            continue
        east, north, depth = value
        cells.add(cell)
        wet = depth > criteria.min_depth_m
        wet_flags.append(wet)
        if not wet:
            continue
        wet_cells.add(cell)
        magnitude = hypot(east, north)
        if not isfinite(magnitude) or magnitude <= criteria.min_vector_magnitude:
            continue
        alignment = normal_east * (east / magnitude) + normal_north * (north / magnitude)
        # Suppress roundoff for exact tangent and parallel alignments.
        if abs(alignment) <= 1e-12:
            alignment = 0.0
        elif abs(alignment) >= 1.0 - 1e-12:
            alignment = copysign(1.0, alignment)
        reverse += int(alignment < 0)
        oblique += int(0 <= alignment < criteria.min_coherence)
        normal_components.append(magnitude * alignment)

    scale = max(map(abs, normal_components), default=0.0)
    net_normal_fraction = None
    if scale:
        scaled_components = [component / scale for component in normal_components]
        net_normal_fraction = fsum(scaled_components) / fsum(map(abs, scaled_components))
    crossing = replace(
        result,
        crossing_positions=count,
        crossing_valid=count - wet_flags.count(None),
        crossing_wet=wet_flags.count(True),
        crossing_cells=len(cells),
        crossing_wet_cells=len(wet_cells),
        crossing_directional=len(normal_components),
        crossing_reverse=reverse,
        crossing_oblique=oblique,
        crossing_net_normal_fraction=net_normal_fraction,
    )
    warnings = _crossing_warnings(wet_flags, criteria, crossing)
    return replace(crossing, outcome="review_required" if warnings else "accepted", warnings=warnings)


def _crossing_warnings(wet_flags: list[bool | None], criteria: SamplingCriteria, result: Placement) -> tuple[str, ...]:
    warnings = result.warnings
    if result.crossing_valid < result.crossing_positions:
        warnings += ("incomplete_crossing_hydraulic_coverage",)
    if wet_flags[0] is False or wet_flags[-1] is False:
        warnings += ("dry_near_crossing_bank",)
    if result.crossing_wet_cells < criteria.min_crossing_cells:
        warnings += ("under_resolved_wet_crossing_cells",)
    if result.crossing_wet > 1:
        first = wet_flags.index(True)
        last = len(wet_flags) - 1 - wet_flags[::-1].index(True)
        if False in wet_flags[first + 1 : last]:
            warnings += ("separated_wet_paths_review_bypass",)
    if result.crossing_directional < result.crossing_wet:
        warnings += ("weak_directional_support_across_crossing",)
    if result.crossing_reverse:
        warnings += ("reversing_flow_across_crossing",)
    if result.crossing_oblique:
        warnings += ("oblique_flow_across_crossing",)
    net_normal_fraction = result.crossing_net_normal_fraction
    if (
        net_normal_fraction is not None
        and abs(net_normal_fraction) < criteria.min_coherence
        and result.crossing_reverse
    ):
        warnings += ("opposing_flow_cancellation_across_crossing",)
    return warnings


def _geometry_warnings(
    line: LineString,
    axis: LineString,
    site: Polygon,
    downstream: tuple[float, float],
    anchor: Point,
    criteria: SamplingCriteria,
    neighbors: Sequence[BaseGeometry],
    *,
    multipart: bool,
) -> tuple[str, ...]:
    warnings: tuple[str, ...] = ()
    if line.length / criteria.cell_size_m < criteria.min_crossing_cells:
        warnings += ("under_resolved_crossing",)
    projections = [
        (coord[0] - anchor.x) * downstream[0] + (coord[1] - anchor.y) * downstream[1] for coord in site.exterior.coords
    ]
    if line.length > max(projections) - min(projections) + criteria.geometry_tolerance_m:
        warnings += ("crossing_wider_than_site_downstream_extent_review_end_caps",)
    if multipart:
        warnings += ("multipart_extent_review_bypass",)
    if any(other.intersects(axis) or other.distance(anchor) <= criteria.radius_m for other in neighbors):
        warnings += ("nearby_channel_junction_or_bypass_review",)
    return warnings


def place_section(
    extent: BaseGeometry | None,
    station: BaseGeometry | None,
    *,
    polygon_only: bool,
    criteria: SamplingCriteria,
    sample: VectorSampler,
    support_id: SupportLocator,
    nearby_extents: Iterable[BaseGeometry] = (),
) -> Placement:
    """Return one direction-aligned crossing or an explicit unresolved result."""
    anchor, site, reason = _anchor_and_site(extent, station, polygon_only=polygon_only)
    if site is None or anchor is None:
        return Placement(anchor, "rejected", reason)
    neighbors = [
        other
        for other in nearby_extents
        if isinstance(other, Polygon | MultiPolygon) and not other.is_empty and other.is_valid
    ]
    if any(other.covers(anchor) or site.intersection(other).area > 0 for other in neighbors):
        return Placement(anchor, "rejected", "overlapping_reporting_extents")
    support, reason = _sample_support(site, anchor, criteria, sample, support_id)
    reason = reason or _support_failure(support, criteria)
    result = Placement(anchor, "rejected", reason, support=support)
    if reason:
        return result
    east, north = support.east, support.north
    if east is None or north is None:
        return replace(result, reason="no_vectors_above_minimum")
    magnitude = hypot(east, north)
    downstream = east / magnitude, north / magnitude
    bearing = degrees(atan2(*downstream)) % 360.0
    # A headed geometry is directly reviewable even without a QGIS arrow style.
    arrow_length = criteria.spacing_m
    angle = atan2(downstream[1], downstream[0])
    tip = anchor.x + arrow_length * downstream[0], anchor.y + arrow_length * downstream[1]
    wings = [
        (tip[0] - arrow_length * 0.35 * cos(angle + offset), tip[1] - arrow_length * 0.35 * sin(angle + offset))
        for offset in (-pi / 6, pi / 6)
    ]
    arrow = LineString([(anchor.x, anchor.y), tip, wings[0], tip, wings[1]])
    result = replace(result, bearing_deg=bearing, direction_arrow=arrow)
    line, axis, reason, warnings = _unit_transect(
        site, anchor, east=downstream[0], north=downstream[1], tolerance=criteria.geometry_tolerance_m
    )
    if line is None:
        return replace(result, reason=reason)
    perpendicular, orientation = check_line_orientation(line, east, north)
    if abs(perpendicular) * line.length > criteria.geometry_tolerance_m or orientation <= 0:
        return replace(result, reason="section_angle_or_orientation_invalid")
    warnings += _geometry_warnings(
        line, axis, site, downstream, anchor, criteria, neighbors, multipart=isinstance(extent, MultiPolygon)
    )
    resolved = replace(
        result,
        warnings=warnings,
        line=line,
        perpendicular_dot=perpendicular,
        orientation_dot=orientation,
    )
    return _screen_crossing(line, criteria, sample, support_id, resolved)
