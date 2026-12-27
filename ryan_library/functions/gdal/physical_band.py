"""Validate metadata before using a raster band as physical values."""

from pathlib import Path
from typing import Protocol

import numpy as np

from ..hydrology.units import Quantity

_METRE_UNITS = frozenset({"m", "metre", "meter", "metres", "meters"})


class PhysicalBandMetadata(Protocol):
    """Metadata exposed by rasterio for each band."""

    @property
    def units(self) -> tuple[str | None, ...]: ...

    @property
    def scales(self) -> tuple[float, ...]: ...

    @property
    def offsets(self) -> tuple[float, ...]: ...

    @property
    def dtypes(self) -> tuple[str, ...]: ...


def validate_unscaled_band(
    raster: PhysicalBandMetadata, path: str | Path, *, unit: str, allow_untagged_units: bool = False
) -> None:
    """Require real, unpacked samples in the expected unit from a single-band raster.

    Equivalent spellings are accepted, but another numerical scale must be
    converted explicitly before use. Allowing untagged bands preserves the
    caller's assumption; it does not establish the source unit.
    """
    scale, offset = raster.scales[0], raster.offsets[0]
    unit_label = "metre" if unit == "m" else unit
    if scale != 1 or offset != 0:
        msg = (
            f"{path}: band 1 requires unscaled {unit_label} samples with scale 1 and offset 0, "
            f"received scale {scale!r} and offset {offset!r}."
        )
        raise ValueError(msg)
    observed = raster.units[0]
    acceptable_units = _METRE_UNITS if unit == "m" else {unit}
    same_scale = observed in acceptable_units or (observed is not None and Quantity(0, observed).matches_unit(unit))
    if not same_scale and (observed is not None or not allow_untagged_units):
        msg = f"{path}: band 1 requires a {unit_label} unit ({unit!r}), received {observed!r}."
        raise ValueError(msg)
    dtype = raster.dtypes[0]
    if dtype.startswith("complex") or np.dtype(dtype).kind not in "iuf":
        msg = f"{path}: band 1 requires real {unit_label} samples, received {dtype!r}."
        raise ValueError(msg)
