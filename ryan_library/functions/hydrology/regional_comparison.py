"""Comparison arithmetic only. Never write an adopted design value into a held record."""

from dataclasses import dataclass, field
from itertools import pairwise
from math import exp, isfinite, log
from re import fullmatch
from typing import Literal

from .regional_schema import CATCHMENT_INPUT_UNITS
from .units import convert_value

Interpolation = Literal["linear", "semi-log", "log-log"]
FLOW_UNIT = "m³/s"
_COMPOSITE_AREA_UNIT = "km² √(m/km)"
_TRACE_UNITS = {
    **CATCHMENT_INPUT_UNITS,
    "area_sqrt_eas": _COMPOSITE_AREA_UNIT,
    "area_sqrt_slope": _COMPOSITE_AREA_UNIT,
    "length_times_eas_m": "m",
    "clearing_percent": "%",
    "clearing_min_percent": "%",
    "clearing_max_percent": "%",
    "shape": "dimensionless",
    "shape_raw": "dimensionless",
    "shape_effective": "dimensionless",
    "shape_l2_over_a": "dimensionless",
    "reference_coefficient": "dimensionless",
    "event_coefficient": "dimensionless",
    "duration_hours": "h",
    "intensity_mm_per_hour": "mm/h",
    "area_lo": "km²",
    "area_hi": "km²",
    "area_ratio": "dimensionless",
    "factor": "dimensionless",
    "factor_lo": "dimensionless",
    "factor_hi": "dimensionless",
    "weight": "dimensionless",
}


def fringe_warning(reference: str) -> tuple[str, ...]:
    return ("Fringe comparison outside nominated region: " + reference,) if reference.strip() else ()


@dataclass(frozen=True)
class Factor:
    value: float
    lower: float
    upper: float
    lower_factor: float
    upper_factor: float
    weight: float
    interpolation: str
    axis_unit: str | None = field(default=None, kw_only=True)


def interpolate(
    nodes: tuple[tuple[float, float], ...], x: float, mode: Interpolation, *, axis_unit: str | None = None
) -> Factor:
    """No extrapolation. Semi-log uses log area and linear factor."""
    if not nodes or type(x) not in (float, int) or not isfinite(x):
        msg = "Missing nodes or invalid interpolation position"
        raise ValueError(msg)
    if any(not isfinite(a) or not isfinite(b) or b <= 0 or (mode != "linear" and a <= 0) for a, b in nodes) or any(
        first[0] >= second[0] for first, second in pairwise(nodes)
    ):
        msg = "Require ordered nodes and positive factors"
        raise ValueError(msg)
    if mode not in ("linear", "semi-log", "log-log"):
        msg = "Unknown interpolation"
        raise ValueError(msg)
    for pos, y in nodes:
        if x == pos:
            return Factor(y, pos, pos, y, y, 0.0, "node", axis_unit=axis_unit)
    for (lo, a), (hi, b) in pairwise(nodes):
        if lo < x < hi:
            t = (x - lo) / (hi - lo) if mode == "linear" else log(x / lo) / log(hi / lo)
            value = exp(log(a) + t * log(b / a)) if mode == "log-log" else a + t * (b - a)
            return Factor(value, lo, hi, a, b, t, mode, axis_unit=axis_unit)
    msg = "Outside verified factor knots"
    raise ValueError(msg)


@dataclass(frozen=True)
class Comparison:
    catchment_id: str
    method: str
    source_ari_years: int
    source_locator: str
    flow_m3s: float
    inputs: tuple[tuple[str, float], ...]
    references: tuple[str, ...]
    factor: Factor | None = None
    warnings: tuple[str, ...] = ()
    status: Literal["COMPARISON_ONLY"] = field(default="COMPARISON_ONLY", init=False)
    flow_unit: str = field(default=FLOW_UNIT, init=False)

    def __post_init__(self) -> None:
        if (
            isinstance(self.flow_m3s, bool)
            or not isfinite(self.flow_m3s)
            or self.flow_m3s <= 0
            or any(not isfinite(v) for _, v in self.inputs)
        ):
            msg = "Invalid numerical result"
            raise ValueError(msg)

    def flow_in(self, unit: str) -> float:
        """Return the discharge in a compatible flow unit without altering the saved comparison."""
        return convert_value(self.flow_m3s, FLOW_UNIT, unit)

    def trace_unit(self, name: str) -> str | None:
        """Return the effective unit of a known trace term or interpolation field."""
        group, separator, member = name.partition(".")
        if group == "factor" and separator:
            if member in ("lower", "upper"):
                return self.factor.axis_unit if self.factor else None
            return "dimensionless" if member in ("value", "lower_factor", "upper_factor", "weight") else None
        key = member if separator else name
        if key == "predictor":
            return {"GF-L12-S": _COMPOSITE_AREA_UNIT, "GF-L12-N": "km²"}.get(self.method)
        if key.endswith("_deg"):
            return "degree"
        if key.endswith("_m3s"):
            return self.flow_unit
        if key.endswith("_ari_years"):
            return "year"
        if key.endswith("_exponent"):
            return "dimensionless"
        if key == "declared_rainfall_depth_mm" or fullmatch(r"rain_\d+min_\d+ari_mm", key):
            return "mm"
        return _TRACE_UNITS.get(key)
