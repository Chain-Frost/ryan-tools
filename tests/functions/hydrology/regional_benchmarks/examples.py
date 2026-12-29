"""Synthetic regional inputs shared by Ryan Tools workflow and unit tests."""

from dataclasses import replace

from ryan_library.functions.hydrology import kimberley_screening as kimberley
from ryan_library.functions.hydrology import leinster_screening as leinster
from ryan_library.functions.hydrology import wheatbelt_screening as wheatbelt
from ryan_library.functions.hydrology.arr1987.catalogue import METHODS
from ryan_library.functions.hydrology.arr1987.screening import Quantity, Review
from ryan_library.functions.hydrology.regional_methods import Region

SITE = leinster.Review(
    "S1",
    2,
    2.5,
    "synthetic",
    "leinster",
    "representative_incised_channel",
    "synthetic",
    8,
    "equal_area_mainstream",
    "synthetic",
)
NO_SLOPE = replace(
    SITE, eas_m_per_km=None, slope_method="", slope_reference="", missing_slope_reason="Synthetic absence"
)


PRM = "ARR1987_PILBARA_PRM"


REGIONS = (Region("pilbara", "map", True), Region("wheatbelt", "map", False, 5), Region("kimberley", "map", False, 10))
KEY = "ARR1987_PILBARA_IFM"
OTHER = "ARR1987_WB_LOAM_LATERITE_IFM"


def scenario(method_id: str) -> Review:
    method = METHODS[method_id]
    # Representative synthetic values for the marginal input checks only.
    mar = {
        "south_west": 1050,
        "wheatbelt": 500,
        "pilbara": 300,
        "kimberley": 650,
        "gascoyne": 250,
        "arid_interior": 250,
    }[method.region]
    clearing = 40
    if "KARRI_LOAM" in method_id:
        mar, clearing = 1200, 10
    if "ALBANY" in method_id:
        mar = 700
    if "MITCHELL" in method_id:
        mar = 1200
    if "WB_LOAM_CLEARED" in method_id:
        clearing = 80
    return Review(
        "F",
        (method.region,),
        "confirmed",
        "fixture",
        method.physical_class,
        "confirmed",
        "fixture",
        "fixture",
        "equal_area_mainstream",
        "fixture",
        {
            "area_km2": Quantity(100, "km²"),
            "mainstream_length_km": Quantity(20, "km"),
            "eas_m_per_km": Quantity(3, "m/km"),
            "mar_mm": Quantity(mar, "mm/year"),
            "clearing_percent": Quantity(clearing, "%"),
        },
        "ARR1987_chart",
        "fixture",
        "ARR1987",
        "fixture",
        "input_checks_passed_not_engineering_approved",
    )


def kimberley_example(ari: int = 20) -> kimberley.Review:
    return kimberley.Review(
        "SYNTHETIC",
        {
            "area_km2": kimberley.Quantity(1000, "km²"),
            "mainstream_length_km": kimberley.Quantity(60, "km"),
            "eas_m_per_km": kimberley.Quantity(4, "m/km"),
            "latitude_deg": kimberley.Quantity(-16, "degree"),
            "longitude_deg": kimberley.Quantity(127, "degree"),
        },
        "synthetic geometry manifest",
        "equal_area_mainstream",
        "GDA94",
        "central_kimberley",
        "synthetic geographic review",
        "rugged_inland",
        "synthetic physical review",
        kimberley.Rainfall(
            kimberley.Quantity(230, "mm"),
            "ARR1987",
            1440,
            ari,
            "ARI_year",
            "centroid_point",
            "baseline",
            -16,
            127,
            "GDA94",
            "a" * 64,
            "synthetic receipt",
            "b" * 64,
            kimberley.RAIN_INPUT_CHECKS,
        ),
    )


def geometry_row() -> dict[str, str]:
    return {
        "catchment_id": "SYNTHETIC",
        "region": "other",
        "region_evidence": "synthetic upstream region review",
        "area_km2": "1000",
        "centroid_lat_deg": "-16",
        "centroid_lon_deg": "127",
        "outlet_lat_deg": "-16.1",
        "outlet_lon_deg": "127.1",
        "coordinate_crs": "EPSG:4326",
        "mainstream_length_km": "60",
        "eas_m_per_km": "4",
        "slope_method": "equal_area_mainstream",
        "geometry_source": "synthetic manifest SHA256; reviewer; original warnings",
        "slope_source": "synthetic sealed outlet-first profile",
        "mar_mm": "",
        "rain_12h_50ari_mm": "",
        "rain_24h_50ari_mm": "",
        "rainfall_source": "",
    }


def mapped_review(row: dict[str, str]) -> kimberley.Review:
    return kimberley.review_from_geometry_row(
        row,
        region="central_kimberley",
        region_reference="separate synthetic Kimberley review",
        physical_class="rugged_inland",
        physical_reference="synthetic physical review",
    )


def wheatbelt_example(ari: int = 20) -> wheatbelt.Review:
    rain = wheatbelt.Rainfall(
        wheatbelt.Quantity(65, "mm"),
        "ARR1987",
        720,
        min(ari, 20),
        "ARI_year",
        "centroid_point",
        "baseline",
        -32,
        117,
        "EPSG:4283",
        "synthetic grid",
        "a" * 64,
        "synthetic review",
        wheatbelt.RAIN_INPUT_CHECKS,
        "synthetic-version",
        -32.0,
        117.0,
        "EPSG:4283",
        "b" * 64,
    )
    return wheatbelt.Review(
        "SYNTHETIC",
        {
            "area_km2": wheatbelt.Quantity(100, "km²"),
            "mainstream_length_km": wheatbelt.Quantity(15, "km"),
            "eas_m_per_km": wheatbelt.Quantity(4, "m/km"),
            "latitude_deg": wheatbelt.Quantity(-32, "degree"),
            "longitude_deg": wheatbelt.Quantity(117, "degree"),
        },
        "synthetic geometry",
        "equal_area_mainstream",
        "EPSG:4283",
        "reviewed_wheatbelt",
        "reviewed_loam",
        (wheatbelt.Quantity(80, "%"), wheatbelt.Quantity(20, "%"), wheatbelt.Quantity(0, "%")),
        "reviewed_comparable",
        "reviewed_representative",
        "synthetic physical evidence",
        (
            rain,
            replace(rain, ari_years=50, depth=wheatbelt.Quantity(80, "mm")),
            replace(rain, ari_years=50, duration_min=1440, depth=wheatbelt.Quantity(100, "mm")),
        ),
    )
