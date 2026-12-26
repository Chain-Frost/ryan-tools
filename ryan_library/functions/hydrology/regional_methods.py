"""Suggest geographically relevant methods, then optionally calculate comparisons."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from math import isfinite
from pathlib import Path
from typing import Literal, Protocol, cast

from . import flavell
from . import kimberley_screening as k
from . import leinster_screening as g
from . import wheatbelt_screening as w
from .arr1987.catalogue import METHODS, REGIONS
from .arr1987.equations import index_flood, rational
from .arr1987.rainfall import comparison_inputs
from .arr1987.screening import Review
from .method_reference import GROUPS as _FLAVELL
from .method_reference import method_bounds, method_info, method_requirements
from .rainfall_inputs import Location
from .rainfall_inputs.legacy_arr87 import ARR87ContinuousResult
from .regional_comparison import Comparison
from .regional_flow import methods as pilbara
from .regional_schema import CATCHMENT_INPUT_UNITS

__all__ = [
    "Inputs",
    "Mode",
    "Outcome",
    "Polygon",
    "Rain",
    "Region",
    "Suggestion",
    "available_methods",
    "compare_methods",
    "map_regions",
    "method_bounds",
    "method_catalogue",
    "method_info",
    "method_requirements",
    "suggest_methods",
    "validate_selection",
]

Mode = Literal["suggest", "applicable", "nearby", "both"]


@dataclass(frozen=True)
class Region:
    """ARR87 region ID or distinct Flavell study area. Distances are edge-to-edge."""

    name: str
    source: str
    covers_catchment: bool
    distance_km: float = 0.0

    def __post_init__(self) -> None:
        if self.name not in REGIONS and self.name not in _FLAVELL:
            msg = f"Unknown method region {self.name}"
            raise ValueError(msg)
        if not self.source.strip() or type(self.covers_catchment) is not bool:
            msg = "Document regional evidence and full coverage"
            raise ValueError(msg)
        if (
            type(self.distance_km) not in (int, float)
            or not isfinite(self.distance_km)
            or self.distance_km < 0
            or (self.covers_catchment and self.distance_km != 0)
        ):
            msg = "Invalid region distance"
            raise ValueError(msg)


class Polygon(Protocol):
    @property
    def geom_type(self) -> str: ...
    @property
    def is_valid(self) -> bool: ...
    @property
    def is_empty(self) -> bool: ...
    def covers(self, other: "Polygon") -> bool: ...
    def distance(self, other: "Polygon") -> float: ...


def map_regions(catchment: Polygon, boundaries: Mapping[str, Polygon], *, source: str, crs: str) -> tuple[Region, ...]:
    """Measure whole-catchment coverage and edge separation.

    Parameters
    ----------
    catchment : Polygon
        Valid nonempty polygon or multipolygon.
    boundaries : mapping
        Dissolved regional polygons keyed by catalogue region.
    source : str
        Boundary map and edition.
    crs : str
        Common local projected CRS in metres for all inputs.

    Returns
    -------
    tuple of Region
        Coverage and polygon distance in km for each region.

    Raises
    ------
    ValueError
        Invalid geometry, region, evidence or projection units.

    Notes
    -----
    No reprojection. Verify actual coordinate systems before measuring.
    Partial overlap is nearby even when the distance is zero.

    Examples
    --------
    map_regions(basin, zones, source="reviewed map", crs="EPSG:7850")
    """
    from pyproj import CRS

    projection = CRS(crs)
    if (
        not projection.is_projected
        or len(projection.axis_info) < 2
        or any(axis.unit_name != "metre" for axis in projection.axis_info[:2])
    ):
        msg = "Supply projected metre coordinates"
        raise ValueError(msg)
    for shape in (catchment, *boundaries.values()):
        if shape.geom_type not in ("Polygon", "MultiPolygon") or shape.is_empty or not shape.is_valid:
            msg = "Require valid nonempty polygonal geometry"
            raise ValueError(msg)
    if not source.strip():
        msg = "Boundary source required"
        raise ValueError(msg)
    return tuple(
        Region(name, f"{source} ({crs})", bool(zone.covers(catchment)), float(zone.distance(catchment)) / 1000)
        for name, zone in boundaries.items()
    )


@dataclass(frozen=True)
class Suggestion:
    method: str
    region: Region
    requirements: str

    @property
    def category(self) -> Literal["applicable", "nearby"]:
        return "applicable" if self.region.covers_catchment else "nearby"


def suggest_methods(regions: Sequence[Region], *, nearby_km: float) -> tuple[Suggestion, ...]:
    """List geographic candidates without calculating flows.

    Parameters
    ----------
    regions : sequence of Region
        One entry per dissolved region with full-coverage flag and source.
    nearby_km : float
        Nonnegative search radius in km. A crossing has zero distance.

    Returns
    -------
    tuple of Suggestion
        Fully covered methods followed by fringe candidates by distance.

    Raises
    ------
    ValueError
        Missing or repeated region or invalid radius.

    Notes
    -----
    No automatic ranking. Geographic inclusion alone cannot establish physical
    suitability. Pass the reviewed site to available_methods for preflight.

    Examples
    --------
    >>> suggest_methods([Region("leinster", "map", False, 2)], nearby_km=1)
    ()
    """
    if type(nearby_km) not in (int, float) or not isfinite(nearby_km) or nearby_km < 0:
        msg = "Require a finite nonnegative search radius in km"
        raise ValueError(msg)
    if not regions or len({r.name for r in regions}) != len(regions):
        msg = "Supply one assessment per region, dissolve duplicate polygons first"
        raise ValueError(msg)
    candidates: list[Suggestion] = []
    for region in sorted(regions, key=lambda r: (not r.covers_catchment, r.distance_km, r.name)):
        if region.distance_km > nearby_km:
            continue
        for m in METHODS.values():
            if m.region == region.name and m.source_available:
                candidates.append(Suggestion(m.identifier, region, method_requirements(m.identifier)))
        for key in _FLAVELL.get(region.name, ()):
            candidates.append(Suggestion(key, region, method_requirements(key)))
    return tuple(candidates)


@dataclass(frozen=True)
class Rain:
    result: ARR87ContinuousResult
    centroid: Location
    raw_path: Path


@dataclass(frozen=True)
class Inputs:
    catchment_id: str
    arr1987: Review | None = None
    rainfall: Mapping[str, Rain] = field(default_factory=dict[str, Rain])
    pilbara_site: pilbara.Catchment | None = None
    leinster: g.Review | None = None
    kimberley: k.Review | None = None
    wheatbelt: w.Review | None = None
    growth: flavell.Growth | None = None


@dataclass(frozen=True)
class Outcome:
    suggestion: Suggestion
    state: Literal["suggested", "calculated", "blocked"]
    result: Comparison | None = None
    reason: str = ""


_PilbaraRuns = dict[tuple[pilbara.Method, str], pilbara.MethodRun | Exception]


def _pilbara_run(
    site: pilbara.Catchment, method: pilbara.Method, fringe: str, runs: _PilbaraRuns | None
) -> pilbara.MethodRun:
    if runs is None:
        return pilbara.calculate(site, method, fringe_reference=fringe)
    key = method, fringe
    if key not in runs:
        try:
            runs[key] = pilbara.calculate(site, method, fringe_reference=fringe)
        except Exception as exc:  # noqa: BLE001 - retain a whole-series failure for each requested ARI
            runs[key] = exc
    run = runs[key]
    if isinstance(run, Exception):
        raise run.with_traceback(None)
    return run


def _evaluate(  # noqa: C901 - retain the benchmarked validation and calculation order
    site: Inputs, item: Suggestion, ari: int, pilbara_runs: _PilbaraRuns | None
) -> Comparison:
    method = item.method
    region = item.region
    fringe = "" if region.covers_catchment else f"{region.name}, {region.distance_km:g} km, {region.source}"
    if method in METHODS and site.arr1987 is not None:
        if METHODS[method].family == "IFM":
            return index_flood(site.arr1987, method, ari, fringe_reference=fringe)
        rain = site.rainfall.get(method)
        if rain is None:
            msg = "Historical ARR87 rainfall required for this method"
            raise ValueError(msg)
        return rational(
            site.arr1987,
            method,
            ari,
            rainfall=rain.result,
            centroid=rain.centroid,
            raw_path=rain.raw_path,
            fringe_reference=fringe,
        )
    if region.name == "leinster" and site.leinster is not None:
        return flavell.leinster(site.leinster, method, ari, fringe_reference=fringe)
    if region.name == "flavell_kimberley" and site.kimberley is not None:
        return flavell.kimberley(site.kimberley, method, ari, fringe_reference=fringe)
    if region.name == "flavell_wheatbelt" and site.wheatbelt is not None:
        return flavell.wheatbelt(site.wheatbelt, ari, growth=site.growth if ari > 20 else None, fringe_reference=fringe)
    if region.name == "flavell_pilbara" and site.pilbara_site is not None:
        nominated: pilbara.Method = pilbara.METHODS[0] if method == pilbara.METHODS[0] else pilbara.METHODS[1]
        run = _pilbara_run(site.pilbara_site, nominated, fringe, pilbara_runs)
        if ari not in run.flows:
            raise ValueError(run.reason or run.blocked.get(ari, "Missing Pilbara result"))
        trace = [(key, float(v)) for key, v in run.trace.items() if isinstance(v, (float, int))]
        for key, value in run.trace.items():
            if isinstance(value, dict) and (key.startswith("eq_") or key == f"q{ari}_factor"):
                trace.extend(
                    (f"{key}.{name}", float(number))
                    for name, number in cast(dict[str, object], value).items()
                    if isinstance(number, (float, int))
                )
        return Comparison(
            site.catchment_id,
            method,
            ari,
            pilbara.SOURCE,
            run.flows[ari],
            tuple(trace),
            (
                site.pilbara_site.require("region_evidence"),
                site.pilbara_site.require("geometry_source"),
                site.pilbara_site.require("slope_source"),
            ),
            warnings=tuple(run.warnings),
        )
    raise ValueError("Missing method inputs: " + item.requirements)


def _check_candidate(site: Inputs, item: Suggestion, ari: int) -> str:  # noqa: C901 - retain the benchmarked validation and calculation order
    """Check available physical inputs without running the discharge equations."""
    key = item.method
    fringe = "" if item.region.covers_catchment else item.region.source
    if key in METHODS:
        if site.arr1987 is None:
            return "Missing ARR87 catchment review"
        try:
            comparison_inputs(site.arr1987, key, ari, fringe_reference=fringe)
        except ValueError as exc:
            return str(exc)
        if METHODS[key].family == "PRM" and key not in site.rainfall:
            return "Historical ARR87 rainfall required for this method"
    elif key in pilbara.METHODS:
        if site.pilbara_site is None:
            return "Missing Pilbara review"
        c = site.pilbara_site
        try:
            pilbara.require_reviewed_geometry(c)
            if c.require("region") != "pilbara_typical" and not fringe:
                return "Requires typical Pilbara catchment"
            for name in ("geometry_source", "slope_source", "region_evidence"):
                c.require(name)
            if c.require("slope_method") != "equal_area_mainstream":
                return "Require equal-area mainstream slope"
            pilbara.coordinates(c, "centroid")
            pilbara.positive(c, "area_km2")
            pilbara.positive(c, "eas_m_per_km")
            if key == pilbara.METHODS[0]:
                pilbara.positive(c, "mainstream_length_km")
        except ValueError as exc:
            return str(exc)
    elif key in (g.SLOPE, g.NO_SLOPE):
        if site.leinster is None:
            return "Missing Leinster review"
        allowed = {"METHOD_NOT_QUALIFIED"}
        if fringe and site.leinster.region.strip():
            allowed.add("REGION_REVIEW")
        return ", ".join(f for f in g.screen(site.leinster, key, ari).findings if f not in allowed)
    elif key in k.METHODS:
        if site.kimberley is None:
            return "Missing Kimberley review"
        allowed = {"METHOD_NOT_QUALIFIED", "PAIR_UNAVAILABLE"}
        if fringe and site.kimberley.region.strip():
            allowed.add("OUTSIDE_APPLICABILITY")
        return " | ".join(
            f.reason
            for f in k.screen(site.kimberley, key, ari).findings
            if f.status not in allowed and f.reason != k.CALIBRATION_HOLD
        )
    elif key == w.METHOD:
        if site.wheatbelt is None:
            return "Missing Wheatbelt review"
        allowed = {"METHOD_NOT_QUALIFIED", "GROWTH_HELD"}
        if fringe and site.wheatbelt.region.strip() and site.wheatbelt.physical_reference.strip():
            allowed.add("REGION_REVIEW")
        return " | ".join(f.reason for f in w.screen(site.wheatbelt, key, ari).findings if f.status not in allowed)
    return ""


def _check_geometry(site: Inputs) -> None:
    """Do not silently compare different delineations sharing an ID."""
    for key in ("area_km2", "mainstream_length_km", "eas_m_per_km"):
        values: list[object] = []
        for quantities in (
            site.arr1987.quantities if site.arr1987 else None,
            site.kimberley.quantities if site.kimberley else None,
            site.wheatbelt.geometry if site.wheatbelt else None,
        ):
            if quantities is not None and key in quantities:
                # A mismatched declaration is a local screening error, not evidence of a different catchment.
                values.append(quantities[key].value_in(CATCHMENT_INPUT_UNITS[key]))
        if site.leinster is not None:
            values.append(getattr(site.leinster, key))
        if site.pilbara_site is not None:
            try:
                values.append(pilbara.positive(site.pilbara_site, key))
            except pilbara.InputError:
                # Method validation handles missing or invalid fields, including optional 2006 length.
                pass
        numbers = {
            v for v in values if isinstance(v, (float, int)) and not isinstance(v, bool) and 0 < v < float("inf")
        }
        if len(numbers) > 1:
            msg = f"Conflicting catchment input {key}"
            raise ValueError(msg)


def method_catalogue() -> tuple[str, ...]:
    """All implemented local calculation IDs, independent of catchment and event."""
    return tuple(m.identifier for m in METHODS.values() if m.source_available) + tuple(
        key for group in _FLAVELL.values() for key in group
    )


def available_methods(site: Inputs, regions: Sequence[Region], ari: int, *, nearby_km: float) -> tuple[str, ...]:
    """Preflight the input evidence for one original source event.

    Parameters
    ----------
    site : Inputs
        Single catchment with consistent ID, geometry and branch evidence.
    ari : int
        Original recurrence interval in years.
    regions : sequence of Region
        One entry per dissolved region with full-coverage flag and source.
    nearby_km : float
        Nonnegative search radius in km. A crossing has zero distance.

    Returns
    -------
    tuple of str
        IDs from the preliminary screen, suitable for manual selection.

    Raises
    ------
    ValueError
        Unsupported event, inconsistent evidence or failed screening.

    Notes
    -----
    No raw file reads or discharge calculations. Final numerical limits and
    receipt verification can still block the calculation.

    Examples
    --------
    available_methods(site, regions, 20, nearby_km=5)
    """
    return tuple(
        row.suggestion.method
        for row in compare_methods(site, regions, ari, nearby_km=nearby_km)
        if row.state == "suggested"
    )


def validate_selection(methods: Sequence[str] | None) -> None:
    if methods is None:
        return
    if isinstance(methods, str) or not methods or len(set(methods)) != len(methods):
        msg = "Provide a nonempty sequence of distinct method IDs"
        raise ValueError(msg)
    unknown = set(methods).difference(method_catalogue())
    if unknown:
        msg = f"Unknown calculation IDs: {sorted(unknown)}"
        raise ValueError(msg)


def compare_methods(
    site: Inputs,
    regions: Sequence[Region],
    ari: int,
    *,
    nearby_km: float,
    mode: Mode | None = None,
    methods: Sequence[str] | None = None,
) -> tuple[Outcome, ...]:
    """Suggest or calculate regional comparisons for a single event.

    Parameters
    ----------
    site : Inputs
        Single catchment with consistent ID, geometry and branch evidence.
    ari : int
        Original recurrence interval in years.
    regions : sequence of Region
        One entry per dissolved region with full-coverage flag and source.
    nearby_km : float
        Nonnegative search radius in km. A crossing has zero distance.
    mode : {'suggest', 'applicable', 'nearby', 'both'}, optional
        Default suggest, or both when IDs are supplied.
    methods : sequence of str, optional
        Explicit catalogue IDs in the required output order.

    Returns
    -------
    tuple of Outcome
        Suggested, blocked with reason or calculated with comparison trace.

    Raises
    ------
    ValueError
        Invalid site, selection, geography or event.

    Notes
    -----
    Fringe eligibility changes only the geographic test. Project relevance
    remains an engineering decision. Use compare_catchments for batch recovery.

    Examples
    --------
    compare_methods(site, regions, 20, nearby_km=5, methods=["ARR1987_PILBARA_IFM"])
    """
    return _compare_methods(site, regions, ari, nearby_km=nearby_km, mode=mode, methods=methods)


def _compare_methods(  # noqa: C901 - retain the benchmarked validation and calculation order
    site: Inputs,
    regions: Sequence[Region],
    ari: int,
    *,
    nearby_km: float,
    mode: Mode | None,
    methods: Sequence[str] | None,
    pilbara_runs: _PilbaraRuns | None = None,
) -> tuple[Outcome, ...]:
    """Compare one event, optionally reusing Pilbara series from the same site."""
    validate_selection(methods)
    if mode is None:
        mode = "suggest" if methods is None else "both"
    if mode not in ("suggest", "applicable", "nearby", "both") or type(ari) is not int or ari not in pilbara.ARIS:
        msg = "Invalid mode or original source ARI"
        raise ValueError(msg)
    if (
        not site.catchment_id.strip()
        or any(
            r is not None and r.catchment_id != site.catchment_id
            for r in (site.arr1987, site.leinster, site.kimberley, site.wheatbelt)
        )
        or (site.pilbara_site is not None and site.pilbara_site.values.get("catchment_id") != site.catchment_id)
    ):
        msg = "All inputs must identify the same catchment"
        raise ValueError(msg)
    _check_geometry(site)
    rows: list[Outcome] = []
    candidates = suggest_methods(regions, nearby_km=nearby_km)
    if methods is not None:
        by_id = {item.method: item for item in candidates if mode in ("both", "suggest", item.category)}
        outside = [key for key in methods if key not in by_id]
        if outside:
            msg = f"Outside the requested geographic scope: {outside}"
            raise ValueError(msg)
        candidates = tuple(by_id[key] for key in methods)
    for item in candidates:
        if mode == "suggest":
            reason = _check_candidate(site, item, ari)
            rows.append(Outcome(item, "blocked" if reason else "suggested", reason=reason))
        elif mode in ("both", item.category):
            try:
                result = _evaluate(site, item, ari, pilbara_runs)
            except (ValueError, OSError, OverflowError) as exc:
                rows.append(Outcome(item, "blocked", reason=str(exc)))
            else:
                rows.append(Outcome(item, "calculated", result))
    return tuple(rows)
