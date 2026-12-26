"""Version-one regional artifact field contracts, independent of producers and consumers."""

from dataclasses import dataclass

CATCHMENT_FIELDS: tuple[str, ...] = (
    "catchment_id",
    "region",
    "region_evidence",
    "area_km2",
    "centroid_lat_deg",
    "centroid_lon_deg",
    "outlet_lat_deg",
    "outlet_lon_deg",
    "coordinate_crs",
    "mainstream_length_km",
    "eas_m_per_km",
    "slope_method",
    "geometry_source",
    "slope_source",
    "mar_mm",
    "rain_12h_50ari_mm",
    "rain_24h_50ari_mm",
    "rainfall_source",
)

CATCHMENT_INPUT_UNITS: dict[str, str] = {
    "area_km2": "km²",
    "mainstream_length_km": "km",
    "eas_m_per_km": "m/km",
    "mar_mm": "mm/year",
    "rain_12h_50ari_mm": "mm",
    "rain_24h_50ari_mm": "mm",
}


@dataclass(frozen=True)
class InputConversion:
    """Source quantity and reference paired with a converted value or failure."""

    supplied_value: float | str
    supplied_unit: str
    effective_value: float | None
    effective_unit: str
    source: str
    source_header: str | None = None
    error: str = ""


FLOW_FIELDS: tuple[str, ...] = (
    "catchment_id",
    "method",
    "source_ari_years",
    "nominal_aep_percent",
    "aep_percent",
    "aep_convention",
    "flow_m3s",
    "lower_m3s",
    "upper_m3s",
    "status",
    "reason",
    "warnings",
    "source",
    "request_id",
)

COMPARISON_FIELDS: tuple[str, ...] = (
    "catchment_id",
    "comparison",
    "source_ari_years",
    "nominal_aep_percent",
    "aep_percent",
    "aep_convention",
    "flow_2000_m3s",
    "flow_2006_m3s",
    "combined_flow_m3s",
    "controlling_method",
    "comparison_status",
    "reason",
    "engineering_status",
    "status_2000",
    "status_2006",
    "reason_2000",
    "reason_2006",
    "warnings_2000",
    "warnings_2006",
    "comparison_warnings",
    "source_row_2000",
    "source_row_2006",
    "source_manifest_sha256",
    "source_flow_csv_sha256",
    "input_sha256",
)


def geometry_hold_evidence(*sources: str) -> str | None:
    """Recognize legacy geometry hold text and retain the original evidence."""
    evidence = " | ".join(sources)
    return evidence if "engineering hold" in evidence.casefold().replace("_", " ") else None
