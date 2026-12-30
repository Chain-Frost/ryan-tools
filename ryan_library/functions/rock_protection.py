"""Select multi-pipe culvert outlet rock protection from inspectable data."""

from csv import DictReader
from dataclasses import dataclass, replace
from functools import cache
from importlib.resources import files
from importlib.resources.abc import Traversable
from math import isfinite

from .hydrology.units import Quantity

_VELOCITY_BANDS_FILE = "agrd05b_figure_3_17.csv"
_ROCK_CLASSES_FILE = "rock_classes.csv"


@dataclass(frozen=True, slots=True)
class MultiPipeOutletRockProtection:
    """Rock-protection properties selected for a multi-pipe culvert outlet."""

    rock_class: str
    nominal_d50_mm: int
    rock_thickness_m: float
    rounded_rock_d50_mm: int
    rock_d50_mm: int
    apron_length_diameters: int


@dataclass(frozen=True, slots=True)
class _VelocityBand:
    culvert_diameter_m: float
    velocity_lower_exclusive_m_per_s: float
    velocity_upper_inclusive_m_per_s: float
    nominal_d50_mm: int
    apron_length_diameters: int


@dataclass(frozen=True, slots=True)
class _RockClass:
    name: str
    thickness_m: float
    rounded_d50_mm: int
    d50_mm: int


def _data_file(filename: str) -> Traversable:
    return files("ryan_library.functions").joinpath("data", filename)


def _required(row: dict[str, str | None], column: str, filename: str) -> str:
    value = row.get(column)
    if value is None or not value.strip():
        msg = f"Missing {column!r} in {filename}"
        raise ValueError(msg)
    return value


@cache
def _velocity_bands() -> tuple[_VelocityBand, ...]:
    with _data_file(_VELOCITY_BANDS_FILE).open("r", encoding="utf-8") as csv_file:
        rows = tuple(DictReader(csv_file))

    return tuple(
        _VelocityBand(
            culvert_diameter_m=float(_required(row, "culvert_diameter_m", _VELOCITY_BANDS_FILE)),
            velocity_lower_exclusive_m_per_s=float(
                _required(row, "velocity_lower_exclusive_m_per_s", _VELOCITY_BANDS_FILE)
            ),
            velocity_upper_inclusive_m_per_s=float(
                _required(row, "velocity_upper_inclusive_m_per_s", _VELOCITY_BANDS_FILE)
            ),
            nominal_d50_mm=int(_required(row, "nominal_d50_mm", _VELOCITY_BANDS_FILE)),
            apron_length_diameters=int(_required(row, "apron_length_diameters", _VELOCITY_BANDS_FILE)),
        )
        for row in rows
    )


@cache
def _rock_classes() -> tuple[_RockClass, ...]:
    with _data_file(_ROCK_CLASSES_FILE).open("r", encoding="utf-8") as csv_file:
        rows = tuple(DictReader(csv_file))

    classes: list[_RockClass] = []
    for row in rows:
        rounded_d50_text = row.get("d50_rounded_mm")
        if rounded_d50_text is None or not rounded_d50_text.strip():
            continue
        classes.append(
            _RockClass(
                name=_required(row, "rock_class", _ROCK_CLASSES_FILE),
                thickness_m=float(_required(row, "thickness_m", _ROCK_CLASSES_FILE)),
                rounded_d50_mm=int(rounded_d50_text),
                d50_mm=int(_required(row, "d50_mm", _ROCK_CLASSES_FILE)),
            )
        )
    return tuple(classes)


@dataclass(frozen=True, slots=True)
class OutletSelection:
    """Workbook lookup evidence. Velocity is in m/s and diameter is per pipe."""

    result: MultiPipeOutletRockProtection
    culvert_diameter_m: float
    outlet_velocity_m_per_s: float
    velocity_lower_exclusive_m_per_s: float
    velocity_upper_inclusive_m_per_s: float
    pipe_count: int | None
    source_note: str | None
    source: str = "AGRD 05B (2023) Figure 3.17 via 260709_Skyway Options.xlsx, Working AGRD05B_Fig3.17 and Rock_Class"
    supplied_diameter: Quantity | None = None
    supplied_velocity: Quantity | None = None


def multi_pipe_outlet_rock_protection(
    culvert_diameter_m: float,
    outlet_velocity_m_per_s: float,
) -> MultiPipeOutletRockProtection:
    """Select workbook rock protection for a multi-pipe culvert outlet.

    Parameters
    ----------
    culvert_diameter_m : float
        Exact tabulated diameter of one pipe in metres.
    outlet_velocity_m_per_s : float
        Outlet speed in m/s.

    Returns
    -------
    MultiPipeOutletRockProtection
        First class with rounded median stone size at least the required
        nominal size (mm), thickness (m) and apron length in pipe diameters.

    Raises
    ------
    ValueError
        Nonfinite inputs, unsupported band or unavailable rock class.

    Notes
    -----
    Bands use lower < velocity <= upper, matching cell X3 and its peers in
    ``260709_Skyway Options.xlsx``. Use the separate chart for a single pipe
    in a bank. This function assumes a multi-pipe arrangement.

    References
    ----------
    .. [1] Austroads Guide to Road Design Part 5B (2023), Figure 3.17,
       transcribed via the Working AGRD05B_Fig3.17 and Rock_Class tables.
    """
    return _select_outlet(culvert_diameter_m, outlet_velocity_m_per_s).result


def review_multi_pipe_outlet(
    culvert_diameter_m: float | Quantity, outlet_velocity_m_per_s: float | Quantity, *, pipe_count: int
) -> OutletSelection:
    """Return the selected class and its controlling source band.

    Parameters
    ----------
    culvert_diameter_m : float or Quantity
        Tabulated diameter of one pipe in metres, or a declared length.
    outlet_velocity_m_per_s : float or Quantity
        Outlet speed in m/s or a declared velocity, above the lower limit and
        up to the upper limit after explicit unit conversion.
    pipe_count : int
        At least two pipes. A single pipe in a bank requires a different chart.

    Returns
    -------
    OutletSelection
        Figure 3.17 band and workbook class. Apron lengths are minimum values
        in pipe diameters. Supplied quantities are retained when declared.
        Jetting is outside this lookup.

    Raises
    ------
    ValueError
        Unsupported pipe count, velocity or diameter.

    Examples
    --------
    >>> review_multi_pipe_outlet(0.9, 2.9, pipe_count=2).result.nominal_d50_mm
    200
    """
    if type(pipe_count) is not int or pipe_count < 2:
        msg = "Multi-pipe outlet requires at least two pipes"
        raise ValueError(msg)
    diameter = _canonical_value(culvert_diameter_m, "m")
    velocity = _canonical_value(outlet_velocity_m_per_s, "m/s")
    selected = _select_outlet(diameter, velocity, pipe_count)
    return replace(
        selected,
        supplied_diameter=culvert_diameter_m if isinstance(culvert_diameter_m, Quantity) else None,
        supplied_velocity=outlet_velocity_m_per_s if isinstance(outlet_velocity_m_per_s, Quantity) else None,
    )


def _canonical_value(value: float | Quantity, unit: str) -> float:
    if not isinstance(value, Quantity):
        return value
    converted = value.to(unit).value_in(unit)
    if converted is None:
        msg = f"Cannot obtain a finite value in {unit!r}"
        raise ValueError(msg)
    return converted


def _select_outlet(
    culvert_diameter_m: float, outlet_velocity_m_per_s: float, pipe_count: int | None = None
) -> OutletSelection:
    if not isfinite(culvert_diameter_m) or not isfinite(outlet_velocity_m_per_s):
        msg = "Culvert diameter and outlet velocity must be finite"
        raise ValueError(msg)

    matching_band = next(
        (
            band
            for band in _velocity_bands()
            if band.culvert_diameter_m == culvert_diameter_m
            and band.velocity_lower_exclusive_m_per_s < outlet_velocity_m_per_s <= band.velocity_upper_inclusive_m_per_s
        ),
        None,
    )
    if matching_band is None:
        supported_diameters = sorted({band.culvert_diameter_m for band in _velocity_bands()})
        msg = (
            f"No outlet rock-protection band for diameter {culvert_diameter_m:g} m and "
            f"velocity {outlet_velocity_m_per_s:g} m/s; supported diameters are {supported_diameters}"
        )
        raise ValueError(msg)

    rock_class = next(
        (candidate for candidate in _rock_classes() if candidate.rounded_d50_mm >= matching_band.nominal_d50_mm),
        None,
    )
    if rock_class is None:
        msg = f"No rock class for nominal d50 {matching_band.nominal_d50_mm} mm"
        raise ValueError(msg)

    result = MultiPipeOutletRockProtection(
        rock_class=rock_class.name,
        nominal_d50_mm=matching_band.nominal_d50_mm,
        rock_thickness_m=rock_class.thickness_m,
        rounded_rock_d50_mm=rock_class.rounded_d50_mm,
        rock_d50_mm=rock_class.d50_mm,
        apron_length_diameters=matching_band.apron_length_diameters,
    )
    return OutletSelection(
        result,
        culvert_diameter_m,
        outlet_velocity_m_per_s,
        matching_band.velocity_lower_exclusive_m_per_s,
        matching_band.velocity_upper_inclusive_m_per_s,
        pipe_count,
        "Working!K15 corrected to 1.2 m in the source table transcription"
        if culvert_diameter_m == 1.2 and matching_band.velocity_lower_exclusive_m_per_s == 4.5
        else None,
    )


def multi_pipe_outlet_rock_class(culvert_diameter_m: float, outlet_velocity_m_per_s: float) -> str:
    """Return the multi-pipe workbook class in column X.

    Parameters
    ----------
    culvert_diameter_m : float
        Tabulated diameter of each pipe in metres.
    outlet_velocity_m_per_s : float
        Outlet speed in m/s for the multi-pipe band lookup.

    Returns
    -------
    str
        Rock class name from ``multi_pipe_outlet_rock_protection``.

    Raises
    ------
    ValueError
        No supported diameter, speed band or rock class matches the inputs.
    """
    return multi_pipe_outlet_rock_protection(culvert_diameter_m, outlet_velocity_m_per_s).rock_class
