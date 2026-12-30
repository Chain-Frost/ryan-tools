"""Shared unit families and compatibility imports at the PMP Toolkit boundary."""

from typing import cast

import pytest

from ryan_library.functions import engineering_units
from ryan_library.functions.hydrology import units


def test_shared_unit_exports() -> None:
    assert engineering_units.Quantity is units.Quantity
    assert engineering_units.convert_value is units.convert_value
    assert engineering_units.is_known_unit is units.is_known_unit


@pytest.mark.parametrize(
    ("value", "source", "effective", "expected"),
    [
        (100, "ha", "km²", 1),
        (1_000_000, "m2", "km²", 1),
        (60, "min", "s", 3600),
        (1, "hour", "s", 3600),
        (1, "millimetre", "mm", 1),
        (0.1, "cm", "mm", 1),
        (1, "mm/min", "mm/h", 60),
        (1, "mm km2", "m³", 1000),
        (1_000_000, "L", "m³", 1000),
    ],
)
def test_exchange_converts_explicit_scale(value: int | float, source: str, effective: str, expected: int) -> None:
    declared = engineering_units.Quantity(value, source)
    converted = units.Quantity(value, source).to(effective)
    assert converted == declared.to(effective) == engineering_units.Quantity(expected, effective)
    assert converted.supplied == declared
    canonical = engineering_units.Quantity(expected, effective)
    assert canonical.to(effective) is canonical
    assert canonical.supplied is None
    if effective == "s":
        assert isinstance(converted.value, int)


@pytest.mark.parametrize(
    ("source", "effective", "message"),
    [
        ("mm/h", "mm", "Incompatible units"),
        ("mm/year", "mm/h", "Incompatible units"),
        ("mm", "m³", "Incompatible units"),
        ("m³/s", "m²/s", "Incompatible units"),
        ("", "km²", "Unknown unit"),
        (None, "s", "explicit text labels"),
    ],
)
def test_exchange_rejects_incompatible_or_missing_units(source: str | None, effective: str, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        units.Quantity(1, cast(str, source)).to(effective)
