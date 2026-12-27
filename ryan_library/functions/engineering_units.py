"""Pint-backed validation and conversion for supported engineering units.

Annual mean rainfall and event intensity have separate unit families. Source
probability conventions, coordinate datums and equation coefficients do not
participate in unit conversion.
"""

from dataclasses import dataclass, field
from fractions import Fraction
from functools import cache
from math import isfinite
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pint import UnitRegistry


@dataclass(frozen=True)
class _Unit:
    family: str
    pint_name: str


# Only declared engineering labels enter the conversion registry.
_DEFINITIONS = (
    ("area", "m**2", ("m²", "m2", "m^2", "m**2", "square meter", "square metre")),
    ("area", "ha", ("ha", "hectare")),
    (
        "area",
        "km**2",
        ("km²", "km2", "km^2", "km**2", "square kilometer", "square kilometre"),
    ),
    ("length", "mm", ("mm", "millimeter", "millimetre")),
    ("length", "cm", ("cm", "centimeter", "centimetre")),
    ("length", "m", ("m", "meter", "metre")),
    ("length", "km", ("km", "kilometer", "kilometre")),
    ("ratio", "dimensionless", ("m/m", "fraction", "1")),
    ("ratio", "m/km", ("m/km",)),
    ("ratio", "percent", ("%", "percent")),
    ("angle", "degree", ("degree", "deg", "°")),
    (
        "annual_rainfall",
        "mm/year",
        ("mm/year", "mm/yr", "millimeter/year", "millimetre/year"),
    ),
    (
        "annual_rainfall",
        "cm/year",
        ("cm/year", "cm/yr", "centimeter/year", "centimetre/year"),
    ),
    ("annual_rainfall", "m/year", ("m/year", "m/yr", "meter/year", "metre/year")),
    ("time", "s", ("s", "second")),
    ("time", "min", ("min", "minute")),
    ("time", "h", ("h", "hr", "hour")),
    ("velocity", "m/s", ("m/s", "meter/second", "metre/second")),
    ("velocity", "km/h", ("km/h", "km/hr", "kilometer/hour", "kilometre/hour")),
    ("intensity", "mm/h", ("mm/h", "mm/hr", "millimeter/hour", "millimetre/hour")),
    ("intensity", "mm/min", ("mm/min", "millimeter/minute", "millimetre/minute")),
    ("intensity", "mm/s", ("mm/s", "millimeter/second", "millimetre/second")),
    (
        "flow",
        "m**3/s",
        ("m³/s", "m3/s", "m^3/s", "m**3/s", "cubic meter/second", "cubic metre/second"),
    ),
    ("flow", "L/s", ("L/s", "liter/second", "litre/second")),
    ("volume", "m**3", ("m³", "m3", "m^3", "m**3", "cubic meter", "cubic metre")),
    ("volume", "L", ("L", "liter", "litre")),
    ("unit_discharge", "m**2/s", ("m²/s", "m2/s", "m^2/s", "m**2/s")),
)
_UNITS = {alias: _Unit(family, pint_name) for family, pint_name, aliases in _DEFINITIONS for alias in aliases}


@cache
def _registry() -> "UnitRegistry[Fraction]":
    from pint import UnitRegistry

    # Exact Pint factors preserve results at published calibration limits.
    # Pint accepts Fraction here despite the parameter's inferred float type.
    return UnitRegistry[Fraction](non_int_type=Fraction)  # pyright: ignore[reportArgumentType]


def _finite_number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        return value if isfinite(value) else None
    except OverflowError:
        return None


def _compatible_units(source: object, target: object) -> tuple[_Unit, _Unit]:
    if not isinstance(source, str) or not isinstance(target, str):
        msg = "Units must be explicit text labels"
        raise ValueError(msg)
    try:
        source_unit, target_unit = _UNITS[source], _UNITS[target]
    except KeyError as exc:
        msg = f"Unknown unit {exc.args[0]!r}"
        raise ValueError(msg) from exc
    if source_unit.family != target_unit.family:
        msg = f"Incompatible units {source!r} and {target!r}"
        raise ValueError(msg)
    return source_unit, target_unit


def _known_unit(unit: object) -> _Unit | None:
    return _UNITS.get(unit) if isinstance(unit, str) else None


def is_known_unit(unit: object) -> bool:
    """Return whether an explicit label belongs to the supported engineering registry."""
    return _known_unit(unit) is not None


def convert_value(value: float, source: str, target: str) -> float:
    """Convert a finite number between explicit compatible units.

    Raise ValueError for invalid magnitudes, unknown units or incompatible
    units. Pint computes the conversion exactly before rounding to float.
    """
    source_unit, target_unit = _compatible_units(source, target)
    number = _finite_number(value)
    if number is None:
        msg = "Unit conversion requires a finite numeric value"
        raise ValueError(msg)
    if source_unit == target_unit or number == 0:
        return number
    # Pint's context keyword arguments are untyped.
    converted = _registry().convert(  # pyright: ignore[reportUnknownMemberType]
        Fraction(str(number)), source_unit.pint_name, target_unit.pint_name
    )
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
    inputs. Call to() explicitly when a method requires a different scale.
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

    def matches_unit(self, unit: str) -> bool:
        """Return whether both labels describe the same unit at the same scale."""
        source_unit = _known_unit(self.unit)
        return source_unit is not None and source_unit == _known_unit(unit)

    def value_in(self, unit: str) -> float | None:
        """Return the finite magnitude in the expected unit or an equivalent spelling."""
        if not self.matches_unit(unit):
            return None
        return _finite_number(self.value)
