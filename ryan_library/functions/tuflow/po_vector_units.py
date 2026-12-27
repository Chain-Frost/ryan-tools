"""PO placement vector-quantity and canonical-unit contracts."""

from typing import Literal

VectorQuantity = Literal["velocity", "unit_discharge"]


def validate_vector_threshold(
    declared_quantity: VectorQuantity | None, *, vector_source: str, vector_units: str
) -> VectorQuantity:
    """Check the reader's canonical quantity/units against the declared threshold.

    Dataset names and units here are the reader's contract, not independent
    verification of an XMDF's physical units. No vector or threshold rescaling
    is performed.
    """
    if vector_source in ("vector velocity", "velocity") and vector_units == "m/s":
        actual: VectorQuantity = "velocity"
    elif vector_source in ("vector unit flow", "unit flow") and vector_units == "m^2/s":
        actual = "unit_discharge"
    else:
        msg = f"Unsupported PO vector source/unit pair: {vector_source!r}, {vector_units!r}"
        raise ValueError(msg)
    if declared_quantity is not None and actual != declared_quantity:
        msg = (
            f"min_vector_quantity is {declared_quantity!r}, but the selected "
            f"dataset is {actual!r} ({vector_units}); use a threshold for the selected quantity"
        )
        raise ValueError(msg)
    return actual
