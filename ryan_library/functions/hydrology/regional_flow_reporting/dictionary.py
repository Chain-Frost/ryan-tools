"""Hydrology-specific metadata for the upstream Ryan Tools dictionary builder."""

from __future__ import annotations

import re
from collections.abc import Callable
from importlib import import_module
from typing import Any

from .report import Cell, Sheet

# Stable domain keys, independent of the workbook's display labels.
DEFINITIONS: dict[str, tuple[str, str]] = {
    "batch_status": ("Batch calculation status, not an engineering approval", "text"),
    "batch_reason": ("Additional batch refusal or review reason, if distinct from project reason", "text"),
    "batch_warnings": ("Additional batch warnings, if distinct from project warnings", "text"),
    "batch_aep_convention": ("Batch frequency basis; retained independently of project basis", "text"),
    "batch_region": ("Region assessed by the batch comparison", "text"),
    "project_family": ("Family recorded in the sealed project inventory or screening", "text"),
    "project_status": ("Status from the sealed project method inventory", "text"),
    "project_reason": ("Qualification reason from the sealed project inventory", "text"),
    "record_origin": ("Record source or sources reconciled in this row", "text"),
    "plotted_points": ("Number of available points with established annual probability", "integer"),
    "omitted_points": ("Unavailable or unresolved-probability result rows omitted from the chart", "integer"),
    "batch_events": ("Original source ARIs for which the same batch trace value was recorded", "text"),
    "reference_uses": ("Method, catchment and source ARI associations of this exact reference", "text"),
    "scope": ("Method selection decision, published limit or site-specific applicability check", "text"),
    "ari_years": ("Original recurrence interval in years, see aep_convention for interpretation", "number"),
    "category": ("Full coverage or nearby geographic comparison", "text"),
    "region_source": ("Evidence used for the boundary assessment", "text"),
    "distance_km": ("Minimum polygon separation in kilometres", "number"),
    "state": ("Calculation, suggestion or failure state", "text"),
    "event_years": ("Source ARIs in years to which this entry applies", "text"),
    "requirements": ("Required physical characteristics and inputs", "text"),
    "caution": ("Method qualification or interpretation limits", "text"),
    "field": ("Screened or traced quantity", "text"),
    "unit": ("Unit for both the supplied value and the interval", "text"),
    "kind": ("Origin or purpose of this restriction", "text"),
    "minimum": ("Lower limit, see lower_operator for inclusion", "number"),
    "lower_operator": ("Comparison of actual value to the lower limit", "text"),
    "maximum": ("Inclusive upper limit", "number"),
    "actual": ("Available input or derived value in the stated unit", "number"),
    "check": ("Selection state or numerical limit check; never design acceptance", "text"),
    "trace_value": ("Effective input, coefficient, intermediate or interpolation detail in field units", "mixed"),
    "trace_unit": ("Effective unit of the trace value, where applicable and established", "text"),
    "supplied_value": ("Original value declared by the input source", "mixed"),
    "supplied_unit": ("Original unit declared by the input source", "text"),
    "effective_value": ("Input in the calculation or screening unit, where available", "number"),
    "effective_unit": ("Unit expected by the calculation or screen", "text"),
    "input_source": ("Source or review reference for the supplied input", "text"),
    "source_header": ("Original CSV column heading when applicable", "text"),
    "reference": ("Equation locator or supporting project evidence", "text"),
    "catchment_id": ("Unique catchment identifier from the reviewed source", "identifier"),
    "method": ("Stable producer method identifier", "identifier"),
    "method_family": ("Regional method family requested for review", "text"),
    "rainfall_basis": ("Required rainfall calibration basis; not an interchangeable dataset", "text"),
    "source_trace_sha256": ("SHA-256 of the preserved screening trace bytes", "SHA-256"),
    "source_trace_path": ("Relative path to the preserved screening trace", "text"),
    "method_label": ("Human-readable method name", "text"),
    "summary_review": ("Availability, warnings and review status of the six events", "text"),
    "source_table": ("Worksheet containing the detailed source records", "text"),
    "flow_csv_records": ("One-based source data record numbers in event order", "text"),
    "source_csv_record": ("One-based data record number in the corresponding source CSV, excluding header", "integer"),
    "source_trace_record": ("One-based calculation record number in source JSON", "integer"),
    "source_event_kind": ("Original event frequency kind, without probability conversion", "text"),
    "source_event_value": ("Original requested event frequency, in the units indicated by its kind", "number"),
    "source_ari_years": ("Partial-series average recurrence interval in years; not exact annual AEP", "number"),
    "nominal_aep_percent": ("Nominal 100 / ARI label, not exact annual exceedance probability", "number"),
    "aep_percent": ("Annual exceedance probability in percent (0-100), according to probability basis", "number"),
    "aep_convention": ("Source probability convention and any conversion assumption", "text"),
    "flow_m3s": ("Peak discharge in m³/s; blank means unavailable, not zero", "number"),
    "flow_unit": ("Unit of the peak discharge column", "text"),
    "lower_m3s": ("Reported lower discharge bound in m³/s, where available", "number"),
    "upper_m3s": ("Reported upper discharge bound in m³/s, where available", "number"),
    "status": ("Original producer status code; does not imply design acceptance", "text"),
    "status_label": ("Human-readable producer or diagnostic status", "text"),
    "reason": ("Source explanation of result status or refusal", "text"),
    "warnings": ("Original producer warnings", "text"),
    "source": ("Methodology reference", "text"),
    "request_id": ("RFFE request identity binding reviewed external results", "identifier"),
    "region": ("Source region classification code", "text"),
    "region_label": ("Human-readable region classification", "text"),
    "region_evidence": ("Evidence for source region classification", "text"),
    "area_km2": ("Catchment area in km²; invalid source text is retained for review", "number or source text"),
    "centroid_lat_deg": ("Centroid latitude in signed decimal degrees", "number or source text"),
    "centroid_lon_deg": ("Centroid longitude in signed decimal degrees", "number or source text"),
    "outlet_lat_deg": ("Outlet latitude in signed decimal degrees", "number or source text"),
    "outlet_lon_deg": ("Outlet longitude in signed decimal degrees", "number or source text"),
    "coordinate_crs": ("Coordinate reference system of source locations", "text"),
    "mainstream_length_km": ("Reviewed mainstream length in km", "number or source text"),
    "eas_m_per_km": ("Reviewed equal-area slope in m/km", "number or source text"),
    "slope_method": ("Method used to determine source slope", "text"),
    "geometry_source": ("Geometry provenance or engineering hold evidence", "text"),
    "slope_source": ("Slope provenance or engineering hold evidence", "text"),
    "mar_mm": ("Mean annual rainfall in mm", "number or source text"),
    "rain_12h_50ari_mm": ("Source 12-hour, 50-year ARI rainfall depth in mm", "number or source text"),
    "rain_24h_50ari_mm": ("Source 24-hour, 50-year ARI rainfall depth in mm", "number or source text"),
    "rainfall_source": ("Rainfall source and provenance", "text"),
    "comparison": ("Diagnostic comparison identifier, not a design method", "identifier"),
    "flow_2000_m3s": ("Flavell (2000) peak discharge in m³/s", "number"),
    "flow_2006_m3s": ("Flavell (2006) peak discharge in m³/s", "number"),
    "combined_flow_m3s": ("Diagnostic maximum of eligible child flows in m³/s", "number"),
    "controlling_method": ("Stable identifier of the diagnostic controlling child method", "identifier"),
    "controller_label": ("Human-readable controlling child method", "text"),
    "comparison_status": ("Diagnostic comparison status code", "text"),
    "engineering_status": ("Engineering review and acceptance limitations", "text"),
    "status_2000": ("Original Flavell (2000) child status", "text"),
    "status_2006": ("Original Flavell (2006) child status", "text"),
    "reason_2000": ("Original Flavell (2000) child reason", "text"),
    "reason_2006": ("Original Flavell (2006) child reason", "text"),
    "warnings_2000": ("Original Flavell (2000) child warnings", "text"),
    "warnings_2006": ("Original Flavell (2006) child warnings", "text"),
    "comparison_warnings": ("Warnings attached to the diagnostic comparison", "text"),
    "source_row_2000": ("One-based Flavell (2000) source data record number", "integer"),
    "source_row_2006": ("One-based Flavell (2006) source data record number", "integer"),
    "source_manifest_sha256": ("SHA-256 of the original run manifest bytes", "SHA-256"),
    "source_flow_csv_sha256": ("SHA-256 of the original flows CSV bytes", "SHA-256"),
    "input_sha256": ("SHA-256 of the original reviewed input bytes", "SHA-256"),
    "json_pointer": ("JSON pointer identifying the exact source field", "text"),
    "value": ("Original source field value; meaning and units depend on JSON pointer", "mixed"),
    "value_type": ("Original source field type", "text"),
    "item": ("Review check or evidence category", "text"),
    "evidence_or_count": ("Review evidence, status or count corresponding to item", "mixed"),
    "manifest": ("Source manifest filename", "text"),
}


def definition(key: str) -> tuple[str, str]:
    if key.startswith("Q_method_"):
        return f"Comparison peak flow for {key.removeprefix('Q_method_')} (m³/s); blank is unavailable", "number"
    if key in DEFINITIONS:
        return DEFINITIONS[key]
    match = re.fullmatch(r"(Q|status)_(\d+)_(source_ARI_yr|annual_AEP_pct)(?:_m3s)?", key)
    if match:
        event = f"{match[2]}-year source ARI" if match[3] == "source_ARI_yr" else f"{match[2]}% annual AEP"
        if match[1] == "Q":
            return f"Peak discharge for {event}, in m³/s; blank means unavailable", "number"
        return f"Original producer or diagnostic result status for {event}", "text"
    msg = f"Missing regional report dictionary definition: {key}"
    raise ValueError(msg)


def dictionary_sheet(sheets: tuple[Sheet, ...], heading: Callable[[str], str]) -> Sheet:
    """Use the supported upstream API; never pass workbook data through a lossy writer."""
    try:
        pandas: Any = import_module("pandas")
        exporter: Any = import_module("ryan_library.functions.excel_export")
        registry_module: Any = import_module("ryan_library.classes.column_definitions")
    except ImportError as exc:
        msg = "Data dictionary requires the hydrology extra (Ryan Tools)"
        raise ValueError(msg) from exc

    frames: dict[str, Any] = {}
    definitions: dict[str, Any] = {}
    expected: list[tuple[str, str]] = []
    for sheet in sheets:
        # Only schema is needed; no conversion or copy of engineering values.
        frames[sheet.name] = pandas.DataFrame(columns=list(sheet.columns), dtype=object)
        for key in sheet.columns:
            description, value_type = definition(key)
            definitions[key] = registry_module.ColumnDefinition(key, description, value_type)
            expected.append((sheet.name, key))
    registry = registry_module.ColumnMetadataRegistry(
        base_definitions=definitions, sheet_specific={}, prefix_definitions=()
    )
    raw = exporter.build_data_dictionary(sheet_frames=frames, registry=registry)
    rows: list[tuple[Cell, ...]] = []
    for (name, key, description, value_type, _dtype), (expected_name, expected_key) in zip(
        raw.itertuples(index=False, name=None), expected, strict=True
    ):
        if (name, key) != (expected_name, expected_key) or (description, value_type) != definition(expected_key):
            msg = "Ryan Tools dictionary returned inconsistent column metadata"
            raise ValueError(msg)
        # The upstream pandas dtype is intentionally omitted: no engineering values were coerced into pandas.
        rows.append((name, heading(key), key, description, value_type))
    return Sheet(
        "data-dictionary",
        "Actual workbook headings and stable source keys; blank flow means unavailable. Review only.",
        ("worksheet", "column", "source_key", "description", "value_type"),
        tuple(rows),
    )
