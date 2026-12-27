"""Quantity checks independent of hydraulic or GIS implementation."""

import pytest

from ryan_library.functions.tuflow.po_vector_units import VectorQuantity, validate_vector_threshold


@pytest.mark.parametrize(
    ("quantity", "source", "units"),
    [
        ("velocity", "vector velocity", "m/s"),
        ("velocity", "velocity", "m/s"),
        ("unit_discharge", "vector unit flow", "m^2/s"),
        ("unit_discharge", "unit flow", "m^2/s"),
    ],
)
def test_vector_threshold_quantity(quantity: VectorQuantity, source: str, units: str) -> None:
    assert validate_vector_threshold(quantity, vector_source=source, vector_units=units) == quantity
    assert validate_vector_threshold(None, vector_source=source, vector_units=units) == quantity


@pytest.mark.parametrize(
    ("quantity", "source", "units"),
    [("velocity", "unit flow", "m^2/s"), ("unit_discharge", "velocity", "m/s")],
)
def test_incompatible_threshold_quantity(quantity: VectorQuantity, source: str, units: str) -> None:
    with pytest.raises(ValueError, match=r"min_vector_quantity.*selected"):
        validate_vector_threshold(quantity, vector_source=source, vector_units=units)


@pytest.mark.parametrize(
    ("source", "units"),
    [("velocity", "m^2/s"), ("unit flow", "m/s"), ("velocity", "km/h"), ("unknown", "m/s")],
)
def test_invalid_reader_unit_contract(source: str, units: str) -> None:
    with pytest.raises(ValueError, match="Unsupported PO vector source/unit pair"):
        validate_vector_threshold(None, vector_source=source, vector_units=units)
