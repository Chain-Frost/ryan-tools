"""Shared unit families and compatibility imports."""

import pytest

from ryan_library.functions.engineering_units import (
    Quantity,
    convert_value,
    is_known_unit,
)
from ryan_library.functions.hydrology.units import Quantity as HydrologyQuantity


def test_shared_quantity_identity() -> None:
    assert Quantity is HydrologyQuantity


def test_storage_volume_and_unit_discharge() -> None:
    assert convert_value(2500, "L", "m³") == 2.5
    assert Quantity(1, "m2/s").matches_unit("m²/s")
    assert is_known_unit("m^3")
    assert not is_known_unit("unknown")
    with pytest.raises(ValueError, match="Incompatible"):
        convert_value(1, "m³/s", "m²/s")
    with pytest.raises(ValueError, match="Incompatible"):
        convert_value(1, "m²/s", "m²")
