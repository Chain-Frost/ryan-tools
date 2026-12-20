"""WA Book IV method identifiers and conservative sample-domain screening metadata.

No coefficient evaluator or permission to calculate is registered. See docs/methods/wa-arr1987.md.
"""

from dataclasses import dataclass
from types import MappingProxyType
from typing import Literal

ARIS = (2, 5, 10, 20, 50)
SOURCE = "ARR1987 Vol. 1 Book IV §1.4.7 (supplied excerpt; printing unconfirmed)"
VERSION = "0.1.0-qualification"
SOURCE_SHA256 = "dbf71741cbd18f4885dd3c5aedec3f8f2bef11448d28cdc27d36c7a80c0b2c63"
Family = Literal["PRM", "IFM"]
HOLD = "Original printing, source rights, independent applicability/validation and engineering acceptance pending."


@dataclass(frozen=True)
class Bound:
    field: str
    minimum: float
    maximum: float


@dataclass(frozen=True)
class Method:
    identifier: str
    region: str
    physical_class: str
    family: Family
    source_locator: str
    sample: tuple[Bound, ...]
    source_available: bool = True
    hold: str = HOLD
    lower_clearing_exclusive: float | None = None


def _bounds(
    area: tuple[float, float],
    length: tuple[float, float],
    slope: tuple[float, float],
    mar: tuple[float, float],
    clearing: tuple[float, float] | None = None,
    relief: tuple[float, float] | None = None,
) -> tuple[Bound, ...]:
    bounds = (
        Bound("area_km2", *area),
        Bound("mainstream_length_km", *length),
        Bound("eas_m_per_km", *slope),
        Bound("mar_mm", *mar),
    )
    if clearing is not None:
        bounds += (Bound("clearing_percent", *clearing),)
    if relief is not None:
        bounds += (Bound("length_times_eas_m", *relief),)
    return bounds


# All ranges are sample marginals, not source-published hard cutoffs. Conservative
# review policy also intersects the sample ranges with factor-table nodes.
_JARRAH_LATERITE_PRM = _bounds((0.725, 544), (0.7, 47), (2.3, 48.9), (730, 1300), (0, 65), (34.2, 296))
_JARRAH_LATERITE_IFM = _bounds((0.725, 688), (0.7, 53), (2.3, 48.9), (730, 1300), (0, 65), (34.2, 296))
_JARRAH_LOAM_PRM = _bounds((0.818, 458), (0.57, 59.4), (0.96, 74.3), (650, 1200), (0, 100))
_JARRAH_LOAM_IFM = _bounds((0.818, 4030), (1.57, 237), (0.96, 74.3), (650, 1275), (0, 100))
_LOW_JARRAH = _bounds((18.9, 1850), (6.4, 107), (1.65, 10.5), (815, 1100), (30, 65), (56.7, 258))
_KARRI = _bounds((2.08, 906), (3.17, 47.6), (2.44, 20), (1070, 1410), (0, 15))
_WB_CLEARED = _bounds((0.034, 20500), (0.492, 440), (0.65, 40.3), (300, 600), (75, 100))
_WB_MIXED = _bounds((0.034, 20500), (0.492, 440), (0.65, 83.4), (300, 680), (0, 100))
_ALBANY = _bounds((7.33, 2860), (3.6, 109), (1.92, 28.3), (620, 900), (0, 100))
_PILBARA_PRM = _bounds((40.5, 7980), (10, 194), (1.43, 3.77), (230, 400))
_PILBARA_IFM = _bounds((40.5, 49600), (10, 498), (0.88, 3.77), (230, 400))
_KIMBERLEY = _bounds((29.6, 44900), (11.9, 410), (0.98, 4.30), (450, 850))
_MITCHELL = _bounds((67.7, 1730), (16.1, 113), (1.85, 10.3), (1050, 1420))


def _method(
    key: str,
    region: str,
    physical: str,
    family: Family,
    locator: str,
    bounds: tuple[Bound, ...],
    *,
    available: bool = True,
    hold: str | None = None,
    clearing_above: float | None = None,
) -> Method:
    return Method(
        f"ARR1987_{key}_{family}",
        region,
        physical,
        family,
        locator,
        bounds,
        available,
        hold or HOLD,
        clearing_above,
    )


def _catalogue() -> dict[str, Method]:
    entries = [
        _method(
            "SW_JARRAH_LATERITE", "south_west", "jarrah_laterite", "PRM", "pp.16-17 eqs 1.14-1.15", _JARRAH_LATERITE_PRM
        ),
        _method("SW_JARRAH_LATERITE", "south_west", "jarrah_laterite", "IFM", "pp.16-17 eq 1.16", _JARRAH_LATERITE_IFM),
        _method("SW_JARRAH_LOAM", "south_west", "jarrah_loam", "PRM", "p.17 eqs 1.17-1.18", _JARRAH_LOAM_PRM),
        _method("SW_JARRAH_LOAM", "south_west", "jarrah_loam", "IFM", "p.17 eq 1.19", _JARRAH_LOAM_IFM),
        _method("SW_LOW_JARRAH_SAND", "south_west", "low_jarrah_sand", "PRM", "p.17 iii; eqs 1.14-1.15", _LOW_JARRAH),
        _method("SW_LOW_JARRAH_SAND", "south_west", "low_jarrah_sand", "IFM", "p.17 iii; eq 1.16", _LOW_JARRAH),
        _method("SW_KARRI_LOAM", "south_west", "karri_loam", "PRM", "p.17 iv; eqs 1.20-1.21", _KARRI),
        _method("SW_KARRI_LOAM", "south_west", "karri_loam", "IFM", "p.17 iv; eq 1.22", _KARRI),
        _method(
            "SW_KARRI_CLEARED",
            "south_west",
            "karri_loam",
            "PRM",
            "p.17 iv; eqs 1.17-1.18",
            _JARRAH_LOAM_PRM,
            clearing_above=15,
        ),
        _method(
            "SW_KARRI_CLEARED",
            "south_west",
            "karri_loam",
            "IFM",
            "p.17 iv; eq 1.19",
            _JARRAH_LOAM_IFM,
            clearing_above=15,
        ),
        _method("WB_LOAM_CLEARED", "wheatbelt", "loam", "PRM", "p.18 eqs 1.23-1.24", _WB_CLEARED),
        _method("WB_LOAM_CLEARED", "wheatbelt", "loam", "IFM", "p.18 eq 1.25", _WB_CLEARED),
        _method("WB_LOAM_LATERITE", "wheatbelt", "loam_or_laterite", "PRM", "p.18 eqs 1.26-1.27", _WB_MIXED),
        _method("WB_LOAM_LATERITE", "wheatbelt", "loam_or_laterite", "IFM", "p.18 eq 1.28", _WB_MIXED),
        _method("WB_SAND", "wheatbelt", "sand", "PRM", "p.18 iii; eqs 1.26-1.27", _WB_MIXED),
        _method("WB_SAND", "wheatbelt", "sand", "IFM", "p.18 iii; eq 1.28", _WB_MIXED),
        _method("WB_ALBANY_SAND", "wheatbelt", "albany_sand", "PRM", "p.18 iv; eqs 1.26-1.27", _ALBANY),
        _method("WB_ALBANY_SAND", "wheatbelt", "albany_sand", "IFM", "p.18 iv; eq 1.28", _ALBANY),
        _method("PILBARA", "pilbara", "loam", "PRM", "pp.18-19 eqs 1.29-1.30", _PILBARA_PRM),
        _method("PILBARA", "pilbara", "loam", "IFM", "p.19 eq 1.31", (*_PILBARA_IFM, Bound("area_km2", 1, 10000))),
        _method(
            "KIMBERLEY",
            "kimberley",
            "mixed_sand_loam_rock",
            "PRM",
            "p.19 eqs 1.32-1.33",
            (*_KIMBERLEY, Bound("mainstream_length_km", 1, 250)),
        ),
        _method(
            "KIMBERLEY",
            "kimberley",
            "mixed_sand_loam_rock",
            "IFM",
            "p.19 eq 1.34",
            (*_KIMBERLEY, Bound("area_km2", 1, 10000)),
        ),
        _method("MITCHELL_PLATEAU", "kimberley", "mitchell_plateau", "PRM", "p.19 ii; eqs 1.32-1.33", _MITCHELL),
        _method(
            "MITCHELL_PLATEAU",
            "kimberley",
            "mitchell_plateau",
            "IFM",
            "p.19 ii; no index recommendation",
            (),
            available=False,
            hold="No published Mitchell Plateau IFM recommendation.",
        ),
        _method(
            "EASTERN_GOLDFIELDS",
            "arid_interior",
            "eastern_goldfields",
            "PRM",
            "pp.19-20; eqs 1.23-1.24, Arid factor row",
            (),
            hold="Single calibration catchment; no verified applicability envelope, historical rainfall and independent engineering acceptance outstanding.",
        ),
        _method(
            "EASTERN_GOLDFIELDS",
            "arid_interior",
            "eastern_goldfields",
            "IFM",
            "pp.19-20; no regional index equation",
            (),
            available=False,
            hold="No verified Eastern Goldfields IFM equation.",
        ),
        _method(
            "GASCOYNE",
            "gascoyne",
            "gascoyne",
            "PRM",
            "p.19 ii; insufficient evidence",
            (),
            available=False,
            hold="No firm Gascoyne PRM recommendation.",
        ),
        _method(
            "GASCOYNE",
            "gascoyne",
            "gascoyne",
            "IFM",
            "p.19 ii; insufficient evidence",
            (),
            available=False,
            hold="No firm Gascoyne IFM recommendation.",
        ),
    ]
    return {m.identifier: m for m in entries}


METHODS = MappingProxyType(_catalogue())
REGIONS = frozenset(m.region for m in METHODS.values())
