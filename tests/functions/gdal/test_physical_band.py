"""Canonical raster band contracts retain metadata distinctions."""

from dataclasses import dataclass

import pytest

from ryan_library.functions.gdal.physical_band import validate_unscaled_band


@dataclass
class Band:
    units: tuple[str | None, ...]
    scales: tuple[float, ...] = (1.0,)
    offsets: tuple[float, ...] = (0.0,)
    dtypes: tuple[str, ...] = ("float64",)


@pytest.mark.parametrize("unit", ["m/s", "metre/second", "meter/second"])
def test_speed_equivalent_spellings(unit: str) -> None:
    validate_unscaled_band(Band((unit,)), "velocity.tif", unit="m/s")


@pytest.mark.parametrize("unit", ["km/h", "m", "unknown", None])
def test_speed_scaling_or_unknown_refused(unit: str | None) -> None:
    with pytest.raises(ValueError, match="requires a m/s unit"):
        validate_unscaled_band(Band((unit,)), "velocity.tif", unit="m/s")


def test_explicit_untagged_compatibility_is_not_a_conversion() -> None:
    validate_unscaled_band(Band((None,)), "velocity.tif", unit="m/s", allow_untagged_units=True)
    with pytest.raises(ValueError, match="requires unscaled"):
        validate_unscaled_band(Band(("m/s",), scales=(0.1,)), "velocity.tif", unit="m/s")
