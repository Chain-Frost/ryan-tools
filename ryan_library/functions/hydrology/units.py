"""Explicit conversions for units used by the hydrology methods.

Annual mean rainfall and event intensity have separate unit families. Source
probability conventions, coordinate datums and equation coefficients do not
participate in unit conversion.
"""

from dataclasses import dataclass, field
from fractions import Fraction
from math import isfinite


@dataclass(frozen=True)
class _Unit:
    dimension: str
    scale: Fraction


_DEFINITIONS = (
    ("area", Fraction(1), ("m²", "m2", "m^2")),
    ("area", Fraction(10_000), ("ha",)),
    ("area", Fraction(1_000_000), ("km²", "km2", "km^2")),
    ("length", Fraction(1, 1000), ("mm",)),
    ("length", Fraction(1, 100), ("cm",)),
    ("length", Fraction(1), ("m",)),
    ("length", Fraction(1000), ("km",)),
    ("ratio", Fraction(1), ("m/m", "fraction", "1")),
    ("ratio", Fraction(1, 1000), ("m/km",)),
    ("ratio", Fraction(1, 100), ("%", "percent")),
    ("angle", Fraction(1), ("degree", "deg", "°")),
    ("annual_rainfall", Fraction(1), ("mm/year", "mm/yr")),
    ("annual_rainfall", Fraction(10), ("cm/year", "cm/yr")),
    ("annual_rainfall", Fraction(1000), ("m/year", "m/yr")),
    ("time", Fraction(1), ("s",)),
    ("time", Fraction(60), ("min",)),
    ("time", Fraction(3600), ("h", "hr")),
    ("velocity", Fraction(1), ("m/s",)),
    ("velocity", Fraction(5, 18), ("km/h", "km/hr")),
    ("intensity", Fraction(1), ("mm/h", "mm/hr")),
    ("intensity", Fraction(60), ("mm/min",)),
    ("intensity", Fraction(3600), ("mm/s",)),
    ("flow", Fraction(1), ("m³/s", "m3/s", "m^3/s")),
    ("flow", Fraction(1, 1000), ("L/s",)),
)
_UNITS = {alias: _Unit(dimension, scale) for dimension, scale, aliases in _DEFINITIONS for alias in aliases}


def _finite_number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        return value if isfinite(value) else None
    except OverflowError:
        return None


def _scale(source: object, target: object) -> Fraction:
    if not isinstance(source, str) or not isinstance(target, str):
        msg = "Units must be explicit text labels"
        raise ValueError(msg)
    try:
        source_unit, target_unit = _UNITS[source], _UNITS[target]
    except KeyError as exc:
        msg = f"Unknown unit {exc.args[0]!r}"
        raise ValueError(msg) from exc
    if source_unit.dimension != target_unit.dimension:
        msg = f"Incompatible units {source!r} and {target!r}"
        raise ValueError(msg)
    return source_unit.scale / target_unit.scale


def _known_unit(unit: object) -> bool:
    return isinstance(unit, str) and unit in _UNITS


def convert_value(value: float, source: str, target: str) -> float:
    """Convert a finite number between explicit compatible units.

    Raise ValueError for invalid magnitudes, unknown units or incompatible
    units. Ratio conversions use a rational scale and round once to float.
    """
    factor = _scale(source, target)
    number = _finite_number(value)
    if number is None:
        msg = "Unit conversion requires a finite numeric value"
        raise ValueError(msg)
    if factor == 1 or number == 0:
        return number
    converted = Fraction(str(number)) * factor
    try:
        result = float(converted)
    except OverflowError as exc:
        msg = f"Value out of range in {target!r}"
        raise ValueError(msg) from exc
    if result == 0:
        msg = f"Value out of range in {target!r}"
        raise ValueError(msg)
    if isinstance(number, int) and converted.denominator == 1:
        return converted.numerator
    return result


@dataclass(frozen=True)
class Quantity:
    """A declared magnitude and unit, with optional provenance from conversion.

    Construction retains invalid declarations for workflows that report held
    inputs. Call to() explicitly to convert before submitting to a method.
    """

    value: object
    unit: str
    supplied: "Quantity | None" = field(default=None, repr=False, compare=False, kw_only=True)

    def to(self, unit: str) -> "Quantity":
        """Return a converted quantity with the initial declaration preserved."""
        number = _finite_number(self.value)
        if number is None:
            msg = "Unit conversion requires a finite numeric value"
            raise ValueError(msg)
        value = convert_value(number, self.unit, unit)
        if unit == self.unit:
            return self
        return Quantity(value, unit, supplied=self.supplied or self)

    def value_in(self, unit: str) -> float | None:
        """Return the finite magnitude in an exact expected unit, or None."""
        if not _known_unit(self.unit) or not _known_unit(unit) or self.unit != unit:
            return None
        return _finite_number(self.value)
