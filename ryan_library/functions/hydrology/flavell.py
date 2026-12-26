"""Flavell (2012) §§5-7, source ARIs. See docs/work/issue-38-regional-equations.md."""

from math import isfinite
from typing import Literal

from . import kimberley_screening as k
from . import leinster_screening as g
from . import wheatbelt_screening as w
from .regional_comparison import Comparison, Factor, fringe_warning, interpolate

# k, exponent on A*sqrt(Se) or A, exponent on adjusted shape. Eqs 32-43.
LEINSTER = {
    g.SLOPE: (
        (0.16, 0.82, -0.35),
        (0.48, 0.84, -0.33),
        (0.89, 0.84, -0.34),
        (1.45, 0.85, -0.33),
        (2.44, 0.82, -0.36),
        (3.28, 0.83, -0.35),
    ),
    g.NO_SLOPE: (
        (0.38, 0.70, -0.29),
        (0.86, 0.72, -0.27),
        (2.15, 0.72, -0.28),
        (3.53, 0.73, -0.27),
        (5.78, 0.71, -0.30),
        (7.87, 0.72, -0.29),
    ),
}


def _leinster(method: str, ari: int, predictor: float, shape: float) -> float:
    coefficient, p, r = LEINSTER[method][g.ARIS.index(ari)]
    return coefficient * predictor**p * max(shape, 1 / shape) ** r


def leinster(review: g.Review, method: str, ari: int, *, fringe_reference: str = "") -> Comparison:
    """Estimate a Leinster flood using the nominated Flavell regression.

    Parameters
    ----------
    review : leinster_screening.Review
        Representative incised channel, area A (km²), length L (km) and
        reviewed equal-area slope S (m/km) or a documented reason for absence.
    method : str
        GF-L12-S with slope or GF-L12-N without slope. No automatic fallback.
    ari : int
        Original recurrence interval in years. See method_info(method).aris.
    fringe_reference : str, optional
        Boundary evidence for an adjacent comparison. All other checks remain.

    Returns
    -------
    Comparison
        Peak discharge in m³/s, source event, numerical trace, references and
        warnings. Comparison only. No automatic adoption or frequency conversion.

    Raises
    ------
    ValueError
        Unsupported event, inconsistent evidence or failed screening.

    Notes
    -----
    Flavell (2012) §7, Table 11 and eqs 32-43. Q = c X^p F^r where
    F = max(L²/A, A/L²) and X = A √S with slope or A otherwise.
    Screen raw shape before applying the exponent. No rainfall input.
    Inspect method_bounds(method) before use. Calibration ranges describe the
    sample and do not establish suitability. No event extrapolation.

    Examples
    --------
    For A=4, L=4 and S=9, X=12 and F=4.
    leinster(review, "GF-L12-S", 10) applies the 10-year coefficient row.
    """
    record = g.screen(review, method, ari)
    allowed = {"METHOD_NOT_QUALIFIED"}
    if fringe_reference.strip() and review.region.strip():
        allowed.add("REGION_REVIEW")
    if set(record.findings) - allowed or record.raw_shape is None:
        raise ValueError(", ".join(record.findings))
    x = record.area_sqrt_eas if method == g.SLOPE else review.area_km2
    if x is None:
        msg = "Slope required"
        raise ValueError(msg)
    values = {
        "area_km2": review.area_km2,
        "mainstream_length_km": review.mainstream_length_km,
        "shape": record.raw_shape,
        "predictor": x,
    }
    if review.eas_m_per_km is not None:
        values["eas_m_per_km"] = review.eas_m_per_km
    return Comparison(
        review.catchment_id,
        method,
        ari,
        f"Flavell 2012 §7.5 eq {record.equation}",
        _leinster(method, ari, x, record.raw_shape),
        tuple(values.items()),
        (review.geometry_reference, review.physical_reference, review.slope_reference or review.missing_slope_reason),
        warnings=fringe_warning(fringe_reference),
    )


# Eqs 14-25. Coefficient, area/composite power, R24 power.
AREA = (
    (0.79, 0.472, 0.775),
    (0.40, 0.506, 0.902),
    (0.24, 0.528, 1.0),
    (0.13, 0.549, 1.100),
    (0.06, 0.577, 1.235),
    (0.03, 0.599, 1.337),
)
SLOPE = (
    (16.1, 0.507, 0.0),
    (16.2, 0.572, 0.0),
    (0.82, 0.616, 0.575),
    (0.52, 0.639, 0.658),
    (0.26, 0.670, 0.775),
    (0.15, 0.694, 0.870),
)
K_BOUNDS = {
    "area_km2": (66.5, 18855),
    "mainstream_length_km": (16.81, 222.4),
    "eas_m_per_km": (1.08, 11.05),
    "latitude_deg": (-18.18, -14.5419),
    "longitude_deg": (125.04, 129.535),
    "area_sqrt_eas": (185.6849, 19567),
    "shape_l2_over_a": (2.624, 8.63),
}


def kimberley(review: k.Review, method: str, ari: int, *, fringe_reference: str = "") -> Comparison:  # noqa: C901 - retain the benchmarked validation and calculation order
    """Evaluate one rugged inland Kimberley comparison or its paired maximum.

    Parameters
    ----------
    review : kimberley_screening.Review
        Area A (km²), length (km), equal-area slope S (m/km), signed centroid
        degrees, physical evidence and matching historical 24-hour depth R (mm).
    method : str
        AREA, SLOPE or MAXIMUM constant from kimberley_screening.
    ari : int
        Original recurrence interval in years. See method_info(method).aris.
    fringe_reference : str, optional
        Boundary evidence for an adjacent comparison. All other checks remain.

    Returns
    -------
    Comparison
        Peak discharge in m³/s, source event, numerical trace, references and
        warnings. Comparison only. No automatic adoption or frequency conversion.

    Raises
    ------
    ValueError
        Unsupported event, inconsistent evidence or failed screening.

    Notes
    -----
    Flavell (2012) eqs 14-25. Q = c X^p R^r with X=A or A √S.
    The slope branch omits R at 2 and 5 years. Otherwise require same-event
    historical centroid rainfall. The maximum retains both components for
    inspection. Proposed geometry screens still require confirmation.
    Inspect method_bounds(method) before use. Calibration ranges describe the
    sample and do not establish suitability. No event extrapolation.

    Examples
    --------
    For A=1000 and S=4, the slope predictor is 2000.
    kimberley(review, k.SLOPE, 5) uses that predictor without rainfall.
    """
    record = k.screen(review, method, ari)
    residual = [f for f in record.findings if f.status not in {"METHOD_NOT_QUALIFIED", "PAIR_UNAVAILABLE"}]
    if fringe_reference.strip() and review.region.strip():
        residual = [f for f in residual if f.status != "OUTSIDE_APPLICABILITY"]
    if (
        len(residual) != 1
        or residual[0].status != "APPLICABILITY_UNVERIFIED"
        or residual[0].reason != k.CALIBRATION_HOLD
    ):
        raise ValueError(" | ".join(f.reason for f in record.findings))
    d = dict(record.diagnostics)
    for field, (lo, hi) in K_BOUNDS.items():
        if not lo <= d[field] <= hi:
            msg = f"{field} outside proposed Kimberley comparison bounds"
            raise ValueError(msg)
    j = k.ARIS.index(ari)
    components: list[float] = []
    try:
        if method in (k.AREA, k.MAXIMUM):
            c, p, r = AREA[j]
            d["area_flow_m3s"] = c * d["area_km2"] ** p * d["declared_rainfall_depth_mm"] ** r
            components.append(d["area_flow_m3s"])
        if method in (k.SLOPE, k.MAXIMUM):
            c, p, r = SLOPE[j]
            qs = c * d["area_sqrt_eas"] ** p
            if r:
                qs *= d["declared_rainfall_depth_mm"] ** r
            d["slope_flow_m3s"] = qs
            components.append(qs)
    except OverflowError as exc:
        msg = "Kimberley arithmetic overflow"
        raise ValueError(msg) from exc
    if any(not isfinite(q) or q <= 0 for q in components):
        msg = "Invalid component"
        raise ValueError(msg)
    refs = (record.geometry_reference, record.region_reference, record.physical_reference)
    if record.rainfall_required:
        refs += (record.rainfall_receipt_sha256,)
    return Comparison(
        record.catchment_id,
        method,
        ari,
        "Flavell 2012 " + record.source_locator,
        max(components),
        tuple(d.items()),
        refs,
        warnings=(*fringe_warning(fringe_reference), k.CALIBRATION_HOLD),
    )


# Eqs 26-31. The suspect 100,000 km² column is outside the observed domain.
WHEAT = (
    (0.00453, 0.67, 1.20, 0.0),
    (0.00439, 0.64, 1.32, 0.0),
    (0.00199, 0.67, 1.70, -0.48),
    (0.000238, 0.65, 2.28, -0.56),
)
GROWTH = {50: (2.05, 1.91, 1.77, 1.64, 1.50, 1.36), 100: (3.60, 3.23, 2.87, 2.50, 2.13, 1.77)}
AREAS = (0.1, 1.0, 10.0, 100.0, 1000.0, 10000.0)
Growth = Literal["semi-log", "log-log"]


def _wheatbelt(ari: int, area: float, shape: float, depth: float, growth: Growth | None) -> tuple[float, Factor | None]:
    c, p, r, h = WHEAT[w.ARIS.index(min(ari, 20))]
    anchor = c * area**p * depth**r * shape**h
    if ari <= 20:
        if growth is not None:
            msg = "No growth multiplier for a direct regression"
            raise ValueError(msg)
        return anchor, None
    if growth is None and area not in AREAS:
        msg = "Specify semi-log or log-log for off-node comparisons"
        raise ValueError(msg)
    if growth not in (None, "semi-log", "log-log"):
        msg = "Unknown Table 7 interpolation"
        raise ValueError(msg)
    factor = interpolate(tuple(zip(AREAS, GROWTH[ari], strict=True)), area, growth or "log-log", axis_unit="km²")
    return anchor, factor


def wheatbelt(review: w.Review, ari: int, *, growth: Growth | None = None, fringe_reference: str = "") -> Comparison:
    """Calculate the Flavell cleared agricultural Wheatbelt comparison.

    Parameters
    ----------
    review : wheatbelt_screening.Review
        Reviewed loam, land use, storage, area A (km²), length L (km), equal-area
        slope (m/km), centroid and ARR1987 point receipts for required depths.
    ari : int
        Original recurrence interval in years. See method_info(method).aris.
    growth : {'semi-log', 'log-log'}, optional
        Required between Table 7 nodes for rare events. Omit for direct events.
    fringe_reference : str, optional
        Boundary evidence for an adjacent comparison. All other checks remain.

    Returns
    -------
    Comparison
        Peak discharge in m³/s, source event, numerical trace, references and
        warnings. Comparison only. No automatic adoption or frequency conversion.

    Raises
    ------
    ValueError
        Unsupported event, inconsistent evidence or failed screening.

    Notes
    -----
    Flavell (2012) eqs 26-31. Q = c A^p R^r (L²/A)^h. R is event
    12-hour depth in mm through 20 years. Multiply Q20 by the area factor
    for 50 and 100 years. Semi-log interpolates factor against log area.
    Log-log interpolates log factor against log area. Neither convention is
    qualified. The 50-year 12/24-hour depths also screen the sample.
    Use w.METHOD for method lookup.
    Inspect method_bounds(method) before use. Calibration ranges describe the
    sample and do not establish suitability. No event extrapolation.

    Examples
    --------
    At A=100 km², wheatbelt(review, 50) returns 1.64 * Q20.
    At 150 km² compare both growth choices explicitly.
    """
    record = w.screen(review, w.METHOD, ari)
    allowed = {"METHOD_NOT_QUALIFIED", "GROWTH_HELD"}
    if fringe_reference.strip() and review.region.strip() and review.physical_reference.strip():
        allowed.add("REGION_REVIEW")
    errors = [f.reason for f in record.findings if f.status not in allowed]
    if errors:
        raise ValueError(" | ".join(errors))
    d = dict(record.diagnostics)
    try:
        anchor, factor = _wheatbelt(
            ari, d["area_km2"], d["shape_l2_over_a"], d[f"rain_720min_{min(ari, 20)}ari_mm"], growth
        )
    except OverflowError as exc:
        msg = "Wheatbelt arithmetic overflow"
        raise ValueError(msg) from exc
    if factor:
        d["q20_m3s"] = anchor
    return Comparison(
        record.catchment_id,
        w.METHOD,
        ari,
        "Flavell 2012 " + record.source_locator,
        anchor * (factor.value if factor else 1.0),
        tuple(d.items()),
        record.evidence_references + record.rainfall_receipt_hashes,
        factor,
        warnings=fringe_warning(fringe_reference)
        + (("Unresolved Table 7 interpolation convention.",) if factor and factor.interpolation != "node" else ()),
    )
