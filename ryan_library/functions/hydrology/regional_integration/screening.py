"""Normalize held regional traces without evaluating or qualifying a method."""

from typing import cast

SCHEMAS = {
    "kimberley-screening-trace-v1": (
        "kimberley",
        {"FLAVELL_KIMBERLEY_AREA", "FLAVELL_KIMBERLEY_AREA_SLOPE", "FLAVELL_KIMBERLEY_MAX"},
        "version",
    ),
    "wheatbelt-screening-trace-v1": ("wheatbelt", {"FLAVELL_WHEATBELT_2012"}, "producer_version"),
}
NOMINAL = {2: 50, 5: 20, 10: 10, 20: 5, 50: 2, 100: 1}
BASIS = "partial-series GEV; source ARI; nominal AEP label only"
ROW_FIELDS = {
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
}


def mapping(value: object) -> dict[str, object]:
    """Check that a screening trace component is a dictionary.

    Parameters
    ----------
    value : object
        Decoded component to inspect.

    Returns
    -------
    dict
        Original dictionary without copying or checking individual keys.

    Raises
    ------
    ValueError
        If the component is not a dictionary.
    """
    if not isinstance(value, dict):
        msg = "Expected screening trace object"
        raise ValueError(msg)
    return cast(dict[str, object], value)


def nonblank(value: object) -> str:
    """Require text containing at least one non-whitespace character.

    Parameters
    ----------
    value : object
        Evidence field from a screening trace.

    Returns
    -------
    str
        Original text, preserving surrounding whitespace.

    Raises
    ------
    ValueError
        If the input is blank or is not a string.
    """
    if not isinstance(value, str) or not value.strip():
        msg = "Missing screening evidence"
        raise ValueError(msg)
    return value


def normalize_trace(  # noqa: C901 - retain the benchmarked validation and calculation order
    trace: dict[str, object],
    catchment: dict[str, str],
    geometry_hold: str | None,
    families: tuple[str, ...],
) -> dict[str, object]:
    """Validate a held regional screening trace and preserve its source event.

    Parameters
    ----------
    trace : dict
        Kimberley or Wheatbelt trace with declared inputs and a held result.
    catchment : dict
        Reviewed catchment identifier and geometry and slope references.
    geometry_hold : str or None
        Reason for withholding geometry, or None when geometry is available.
    families : tuple of str
        Requested screening families.

    Returns
    -------
    dict
        Screening evidence with the partial-series ARI in years and a nominal
        AEP label in percent. Annual AEP and discharge estimates in m³/s remain
        unset because the method is unqualified.

    Raises
    ------
    ValueError
        If the schema, event basis, evidence, hold status or references disagree.
    KeyError
        If the reviewed catchment lacks a required identifier or reference.
    """
    schema = nonblank(trace.get("schema"))
    if schema not in SCHEMAS:
        msg = "Unsupported screening trace schema"
        raise ValueError(msg)
    family, methods, version_key = SCHEMAS[schema]
    if family not in families or trace.get(version_key) != "0.3.0-qualification":
        msg = "Unrequested screening family or unsupported producer version"
        raise ValueError(msg)
    row = mapping(trace.get("result"))
    if set(row) != ROW_FIELDS:
        msg = "Unsupported screening row fields"
        raise ValueError(msg)
    cid = nonblank(row["catchment_id"])
    method = nonblank(row["method"])
    if cid != catchment["catchment_id"] or method not in methods:
        msg = "Mismatched screening catchment or method"
        raise ValueError(msg)
    ari = row["source_ari_years"]
    if type(ari) is not int or ari not in NOMINAL:
        msg = "Unsupported source ARI"
        raise ValueError(msg)
    if (
        trace.get("requested_frequency") != ari
        or type(trace.get("requested_frequency")) is not int
        or trace.get("requested_frequency_kind") != "ARI_year"
        or row["nominal_aep_percent"] != NOMINAL[ari]
        or type(row["nominal_aep_percent"]) is not int
        or row["aep_convention"] != BASIS
    ):
        msg = "Incompatible source probability basis"
        raise ValueError(msg)
    if row["status"] != "METHOD_NOT_QUALIFIED" or any(
        row[key] is not None for key in ("aep_percent", "flow_m3s", "lower_m3s", "upper_m3s")
    ):
        msg = "Screening result must remain held with null annual AEP and flows"
        raise ValueError(msg)
    if row["request_id"] != "":
        msg = "Unexpected RFFE request in screening trace"
        raise ValueError(msg)
    declared = mapping(trace.get("declared_inputs"))
    if (
        declared.get("catchment_id") != cid
        or declared.get("geometry_reference") != catchment["geometry_source"]
        or declared.get("slope_reference") != catchment["slope_source"]
        or declared.get("geometry_held") is not (geometry_hold is not None)
    ):
        msg = "Screening trace does not match reviewed geometry disposition"
        raise ValueError(msg)
    if geometry_hold is not None and (
        declared.get("geometry") not in (None, {})
        or declared.get("quantities") not in (None, {})
        or declared.get("rainfall") not in (None, [])
    ):
        msg = "Screening trace enriches held geometry"
        raise ValueError(msg)
    return {
        "catchment_id": cid,
        "method_id": method,
        "method_family": family,
        "methodology_reference": nonblank(row["source"]),
        "producer_version": trace[version_key],
        "source_event_kind": "partial_series_ari_years",
        "source_event_value": ari,
        "source_ari_years": ari,
        "nominal_aep_percent": NOMINAL[ari],
        "annual_aep_percent": None,
        "probability_basis": BASIS,
        "peak_flow_m3s": None,
        "lower_m3s": None,
        "upper_m3s": None,
        "status": row["status"],
        "reason": nonblank(row["reason"]),
        "warnings": nonblank(row["warnings"]),
        "geometry_hold": geometry_hold,
        "request_id": None,
        "trace_schema": schema,
    }
