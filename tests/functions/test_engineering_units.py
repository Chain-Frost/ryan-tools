"""Shared unit families and compatibility imports."""

from ryan_library.functions.engineering_units import Quantity
from ryan_library.functions.hydrology.units import Quantity as HydrologyQuantity


def test_shared_quantity_identity() -> None:
    assert Quantity is HydrologyQuantity
