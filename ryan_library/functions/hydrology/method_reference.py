"""Structured engineering reference derived from the calculation and screening tables."""

from dataclasses import dataclass

from . import flavell as f
from . import kimberley_screening as k
from . import leinster_screening as g
from . import wheatbelt_screening as w
from .arr1987 import catalogue as a
from .arr1987 import equations as eq
from .arr1987.screening import UNITS
from .event_frequency import Basis
from .regional_flow import methods as p

GROUPS: dict[str, tuple[str, ...]] = {
    "flavell_pilbara": p.METHODS,
    "leinster": (g.SLOPE, g.NO_SLOPE),
    "flavell_kimberley": k.METHODS,
    "flavell_wheatbelt": (w.METHOD,),
}


@dataclass(frozen=True)
class Limit:
    field: str
    minimum: float
    maximum: float
    kind: str = "calibration range"
    events: tuple[int, ...] = ()
    exclusive_minimum: bool = False

    @property
    def unit(self) -> str:
        if self.field in UNITS:
            return UNITS[self.field]
        if self.field.endswith("_deg"):
            return "degree"
        if self.field.endswith("_mm"):
            return "mm"
        if self.field.startswith("area_sqrt"):
            return "km² √(m/km)"
        return {"length_times_eas_m": "m", "clearing_min_percent": "%"}.get(self.field, "dimensionless")

    def accepts(self, value: float) -> bool:
        return (value > self.minimum if self.exclusive_minimum else value >= self.minimum) and value <= self.maximum


@dataclass(frozen=True)
class MethodInfo:
    identifier: str
    region: str
    family: str
    source: str
    aris: tuple[int, ...]
    requirements: str
    bounds: tuple[Limit, ...]
    basis: Basis | None
    caution: str


def _arr(m: a.Method) -> MethodInfo:
    seen: set[str] = set()
    limits: list[Limit] = []
    for b in m.sample:
        limits.append(Limit(b.field, b.minimum, b.maximum, "factor table" if b.field in seen else "calibration range"))
        seen.add(b.field)
    if m.lower_clearing_exclusive is not None:
        limits.append(Limit("clearing_percent", m.lower_clearing_exclusive, 100, "physical restriction", (), True))
    if m.physical_class in ("jarrah_laterite", "low_jarrah_sand"):
        nodes = eq.C_JARRAH if m.family == "PRM" else eq.JARRAH
        limits.append(
            Limit(
                "clearing_percent",
                nodes[0][0],
                nodes[-1][0],
                "verified factor table",
                tuple(y for y in a.ARIS if y != 10) if m.family == "PRM" else (),
            )
        )
    if m.physical_class == "mitchell_plateau":
        limits.append(Limit("mainstream_length_km", eq.C_KIMBERLEY[0][0], eq.C_KIMBERLEY[-1][0], "factor table"))
    required = m.physical_class + ", reviewed area, mainstream length, equal-area slope and historical MAR"
    if "clearing_percent" in seen:
        required += ", clearing"
    if m.family == "PRM":
        required += ", historical point IFD (ARR1987 centroid curves)"
    return MethodInfo(
        m.identifier,
        m.region,
        m.family,
        a.SOURCE + " " + m.source_locator,
        a.ARIS,
        required,
        tuple(limits),
        None,
        m.hold,
    )


def method_info(method: str) -> MethodInfo:
    """Look up one implemented ID without site data.

    Parameters
    ----------
    method : str
        Exact identifier from method_catalogue().

    Returns
    -------
    MethodInfo
        Source, original events, physical requirements, bounds and caveats.
        A missing basis requires explicit evidence before plotting.

    Raises
    ------
    ValueError
        Unknown or unavailable equation.

    Examples
    --------
    >>> method_info("ARR1987_PILBARA_IFM").aris
    (2, 5, 10, 20, 50)
    """
    if method in a.METHODS and a.METHODS[method].source_available:
        return _arr(a.METHODS[method])
    region = next((name for name, ids in GROUPS.items() if method in ids), None)
    if region is None:
        msg = f"Unknown calculation ID: {method}"
        raise ValueError(msg)
    caution = "Comparison only. Independent validation outstanding."
    limits: list[Limit] = []
    if method in p.METHODS:
        original = method == p.METHODS[0]
        locator = "eqs 1-7, Table 3" if original else "eqs 8-13, Table 4"
        required = "typical Pilbara, reviewed profile and centroid, area and equal-area slope"
        if original:
            required += ", mainstream length"
        else:
            caution = "Conservative 2000 proxy. Independent 2006 limits unverified."
        limits = [
            Limit(key, *pair, "calibration range" if original else "proxy range")
            for key, pair in p.SAMPLE.items()
            if original or key not in ("mainstream_length_km", "shape_raw")
        ]
        limits.extend(Limit(key, *pair, "optional screening") for key, pair in p.SUPPLEMENTARY.items())
        limits.append(Limit("area_km2", p.AREAS[0], p.AREAS[-1], "factor table", (50, 100)))
    elif method in (g.SLOPE, g.NO_SLOPE):
        slope = method == g.SLOPE
        locator = "§7 Table 11, eqs " + ("32-37" if slope else "38-43")
        required = "representative incised channel, area, mainstream length and " + (
            "equal-area slope evidence" if slope else "documented absence of slope"
        )
        limits = [
            Limit(key, *pair) for key, pair in g.SAMPLE.items() if slope or key not in ("eas_m_per_km", "area_sqrt_eas")
        ]
    elif method in k.METHODS:
        locator = {k.AREA: "eqs 14-19", k.SLOPE: "eqs 20-25", k.MAXIMUM: "eqs 14-25, paired maximum"}[method]
        required = "rugged inland, geometry, centroid, equal-area slope and historical point R24"
        if method == k.SLOPE:
            required += " for ARI ≥10 only"
        limits = [Limit(key, *pair, "provisional screening") for key, pair in f.K_BOUNDS.items()]
        caution = k.CALIBRATION_HOLD
    else:
        locator = "eqs 26-31, Table 7"
        required = "cleared agricultural loam, comparable history and storage, reviewed geometry, historical R12 and 50-year R12/R24"
        limits = [Limit(key, lo, hi) for key, _, lo, hi in w.GEOMETRY]
        limits.extend(Limit(key, *pair) for key, pair in w.DERIVED.items())
        limits.extend(Limit(f"rain_{duration}min_50ari_mm", *pair) for duration, pair in w.RAIN_LIMITS.items())
        limits.append(Limit("clearing_min_percent", w.MIN_CLEARING, 100, "physical restriction"))
        limits.append(Limit("area_km2", f.AREAS[0], f.AREAS[-1], "verified factor table", (50, 100)))
        caution = "Off-node Table 7 interpolation is a sensitivity choice."
    return MethodInfo(
        method, region, "Flavell", p.SOURCE + " " + locator, p.ARIS, required, tuple(limits), "partial", caution
    )


def method_bounds(method: str) -> tuple[Limit, ...]:
    """Return numerical screens. Empty events means every supported ARI. Empty bounds mean no verified envelope."""
    return method_info(method).bounds


def method_requirements(method: str) -> str:
    """Return physical and input evidence required for one calculation ID."""
    return method_info(method).requirements
