"""Pure Flavell (2012) Pilbara RFFP calculations; no GIS or service side effects."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from itertools import pairwise
from math import isfinite, log, sqrt
from typing import Literal

from ..event_frequency import aep_from_ari
from ..regional_schema import CATCHMENT_FIELDS, InputConversion, geometry_hold_evidence

Method = Literal["FLAVELL_PILBARA_2000", "FLAVELL_PILBARA_2006"]
METHODS: tuple[Method, ...] = ("FLAVELL_PILBARA_2000", "FLAVELL_PILBARA_2006")
ARIS = (2, 5, 10, 20, 50, 100)
SAMPLE = {
    "area_km2": (52.5, 7983.0),
    "eas_m_per_km": (0.84, 10.1),
    "latitude_south_deg": (21.13, 23.74),
    "longitude_east_deg": (116.61, 119.81),
    "area_sqrt_slope": (166.7, 10971.2),
    "mainstream_length_km": (25.1, 375.0),
    "shape_raw": (2.1, 6.89),
}
SUPPLEMENTARY = {"mar_mm": (200.0, 350.0), "rain_12h_50ari_mm": (138.0, 234.0), "rain_24h_50ari_mm": (168.9, 279.3)}
NOMINAL_AEPS = (50, 20, 10, 5, 2, 1)
SOURCE = "Flavell (2012), doi:10.7158/W11-865.2012.16.1"
VERSION = "0.1.0-review"


@dataclass(frozen=True)
class Regression:
    """Coefficient and exponents for k X^x LAT^lat LONG^lon F^shape."""

    equation: int
    coefficient: float
    x: float
    latitude: float
    longitude: float
    shape: float = 0.0

    def evaluate(self, x: float, lat: float, lon: float, shape: float) -> float:
        """Evaluate one Pilbara power-law coefficient row.

        Parameters
        ----------
        x : float
            Area in km² times square root of slope in m/km.
        lat, lon : float
            Positive degrees south and east.
        shape : float
            Effective dimensionless shape.

        Returns
        -------
        float
            Peak discharge in m³/s.

        Notes
        -----
        Q = coefficient * x^p * lat^a * lon^b * shape^h.
        Use calculate for screening and growth factors.

        Examples
        --------
        REGRESSIONS[METHODS[0]][2].evaluate(1000 * 2**0.5, 22.5, 118.5, 2.5)
        """
        return self.coefficient * x**self.x * lat**self.latitude * lon**self.longitude * shape**self.shape


# Flavell 2012 p.5 Eq. (1)-(4); p.7 Eq. (8)-(11).
REGRESSIONS: dict[Method, dict[int, Regression]] = {
    "FLAVELL_PILBARA_2000": {
        2: Regression(1, 1.72e-64, 0.80, -12.17, 38.77, -1.05),
        5: Regression(2, 7.47e-46, 0.81, -14.62, 31.40, -0.68),
        10: Regression(3, 2.36e-34, 0.81, -15.24, 26.28, -0.39),
        20: Regression(4, 1.98e-23, 0.79, -15.08, 20.91),
    },
    "FLAVELL_PILBARA_2006": {
        2: Regression(8, 1.91e-59, 0.77, -14.97, 37.95),
        5: Regression(9, 2.73e-39, 0.81, -16.71, 29.42),
        10: Regression(10, 9.38e-28, 0.82, -16.31, 23.67),
        20: Regression(11, 9.38e-19, 0.83, -14.76, 18.40),
    },
}

# Published nodes only, Flavell 2012 Tables 3 and 4. Workbook's added 0.01 node excluded.
AREAS = (0.1, 1.0, 10.0, 100.0, 1000.0, 10000.0, 100000.0)
FACTORS: dict[Method, dict[int, tuple[float, ...]]] = {
    "FLAVELL_PILBARA_2000": {
        50: (1.66, 1.72, 1.78, 1.83, 1.88, 1.93, 2.00),
        100: (2.44, 2.61, 2.75, 2.87, 3.03, 3.20, 3.42),
    },
    "FLAVELL_PILBARA_2006": {
        50: (1.69, 1.70, 1.72, 1.73, 1.74, 1.75, 1.77),
        100: (2.54, 2.58, 2.62, 2.65, 2.69, 2.73, 2.76),
    },
}

INPUT_FIELDS = CATCHMENT_FIELDS


@dataclass(frozen=True)
class Catchment:
    """Input fields in calculation units. Blank means unavailable, never zero."""

    values: dict[str, str]
    input_conversions: Mapping[str, InputConversion] = field(default_factory=dict[str, InputConversion])

    @property
    def identifier(self) -> str:
        return self.values["catchment_id"]

    def number(self, field: str) -> float:
        conversion = self.input_conversions.get(field)
        if conversion is not None and conversion.error:
            msg = "INVALID_INPUT"
            raise InputError(msg, conversion.error)
        raw = self.values.get(field, "").strip()
        if not raw:
            msg = "MISSING_INPUT"
            raise InputError(msg, field)
        try:
            value = float(raw)
        except ValueError as exc:
            msg = "INVALID_INPUT"
            raise InputError(msg, f"{field}: not numeric") from exc
        if not isfinite(value):
            msg = "INVALID_INPUT"
            raise InputError(msg, f"{field}: non-finite")
        return value

    def require(self, field: str) -> str:
        value = self.values.get(field, "").strip()
        if not value:
            msg = "MISSING_INPUT"
            raise InputError(msg, field)
        return value


class InputError(ValueError):
    """An explicitly classified missing/invalid/unsuitable input."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass
class MethodRun:
    """One source method: flows by source ARI, intermediate values and row-specific blockers."""

    flows: dict[int, float] = field(default_factory=dict[int, float])
    trace: dict[str, object] = field(default_factory=dict[str, object])
    warnings: list[str] = field(default_factory=list[str])
    blocked: dict[int, str] = field(default_factory=dict[int, str])
    status: str = "CALCULATED_REVIEW"
    reason: str = ""


def partial_series_aep_percent(ari: int) -> float:
    """Annual exceedance probability if independent Poisson exceedances are assumed."""
    return aep_from_ari(ari, basis="partial")


def frequency_factor(method: Method, ari: int, area_km2: float) -> tuple[float, dict[str, float]]:
    """Read or interpolate a Pilbara Q50/Q20 or Q100/Q20 ratio.

    Parameters
    ----------
    method : Method
        Pilbara 2000 (Table 3) or 2006 (Table 4).
    ari : int
        50 or 100 source years.
    area_km2 : float
        Full area in km² inside the published nodes.

    Returns
    -------
    tuple
        Dimensionless factor and lower/upper areas, factors and log weight.

    Raises
    ------
    InputError
        Area outside the factor table.
    KeyError
        Unknown method or event.

    Notes
    -----
    Exact nodes have zero weight. Between nodes use geometric interpolation
    in log area. Table coverage alone does not establish calibration.

    Examples
    --------
    >>> frequency_factor(METHODS[0], 50, 1000)[0]
    1.88
    """
    if not isfinite(area_km2) or not AREAS[0] <= area_km2 <= AREAS[-1]:
        msg = "OUTSIDE_FACTOR_TABLE"
        raise InputError(msg, "area outside published 0.1-100000 km² factor nodes")
    factors = FACTORS[method][ari]
    if area_km2 in AREAS:
        i = AREAS.index(area_km2)
        v = factors[i]
        return v, {"area_lo": area_km2, "area_hi": area_km2, "factor_lo": v, "factor_hi": v, "weight": 0.0}
    i = next(i for i in range(len(AREAS) - 1) if AREAS[i] < area_km2 < AREAS[i + 1])
    lo, hi = AREAS[i], AREAS[i + 1]
    f_lo, f_hi = factors[i], factors[i + 1]
    weight = log(area_km2 / lo) / log(hi / lo)
    factor = f_lo * (f_hi / f_lo) ** weight
    return factor, {"area_lo": lo, "area_hi": hi, "factor_lo": f_lo, "factor_hi": f_hi, "weight": weight}


def require_reviewed_geometry(c: Catchment) -> None:
    """Respect the catchment handoff's engineering hold, even if fields are populated."""
    evidence = geometry_hold_evidence(c.values.get("geometry_source", ""), c.values.get("slope_source", ""))
    if evidence is not None:
        msg = "MISSING_INPUT"
        raise InputError(msg, f"Held geometry is not a reviewed input: {evidence}")


def positive(c: Catchment, field: str) -> float:
    value = c.number(field)
    if value <= 0:
        msg = "INVALID_INPUT"
        raise InputError(msg, f"{field}: must be positive")
    return value


def coordinates(c: Catchment, prefix: str) -> tuple[float, float]:
    """Contract: signed longitude/latitude in EPSG:4326; southern WA only."""
    if c.require("coordinate_crs") != "EPSG:4326":
        msg = "INVALID_INPUT"
        raise InputError(msg, "coordinate_crs must be EPSG:4326; transform before import")
    lat, lon = c.number(f"{prefix}_lat_deg"), c.number(f"{prefix}_lon_deg")
    if not -90.0 < lat < 0.0 or not 0.0 < lon <= 180.0:
        msg = "INVALID_INPUT"
        raise InputError(msg, f"{prefix} coordinates: signed south latitude / positive east longitude required")
    return lat, lon


def bracket_warning(name: str, v: float, lo: float, hi: float) -> str | None:
    if not lo <= v <= hi:
        return f"OUTSIDE_SAMPLE: {name}={v:.8g}; published 2000 sample [{lo}, {hi}]"
    return None


def calculate(  # noqa: C901 - retain the benchmarked validation and calculation order
    c: Catchment, method: Method, *, allow_extrapolation: bool = False, fringe_reference: str = ""
) -> MethodRun:
    """Evaluate a complete Pilbara RFFP source series for one catchment.

    Parameters
    ----------
    c : Catchment
        Reviewed full area A (km²), equal-area mainstream slope S (m/km),
        EPSG:4326 centroid in signed degrees and, for 2000, length L (km).
    method : Method
        FLAVELL_PILBARA_2000 or FLAVELL_PILBARA_2006.
    allow_extrapolation : bool, optional
        Permit flagged review beyond the sample only. Batch defaults to False.
    fringe_reference : str, optional
        Boundary evidence for an adjacent comparison. All other checks remain.

    Returns
    -------
    MethodRun
        Source ARI to flow (m³/s), trace and warnings. Inspect status, reason
        and blocked for catchment and event failures before accessing flows.

    Notes
    -----
    Flavell (2012) §4. Q = c X^p LAT^a LONG^b F^h. Use X = A √S,
    positive degrees south and east, F = max(L²/A, A/L²) for 2000 and
    unity for 2006. The 2000 Q20 is the larger of the direct estimate and
    Q10 (13.21/8.74) A^0.01. Multiply Q20 by Table 3 or 4 for rare events.
    Rainfall supplies optional domain checks only. See method_bounds(method)
    for sample and proxy limits. No factor extrapolation or design adoption.

    Examples
    --------
    For A=1000, S=2 and L=50, X≈1414.21 and F=2.5.
    calculate(c, METHODS[0]).flows[50] uses 1.88 * Q20 at that node.
    """
    run = MethodRun()
    try:
        require_reviewed_geometry(c)
        if fringe_reference.strip():
            c.require("region")
            run.status = "FRINGE_COMPARISON"
            run.warnings.append("FRINGE_COMPARISON: " + fringe_reference)
        elif c.require("region") != "pilbara_typical":
            msg = "UNSUITABLE_REGION"
            raise InputError(msg, "requires engineer-confirmed typical Pilbara catchment")
        c.require("region_evidence")
        c.require("geometry_source")
        c.require("slope_source")
        if c.require("slope_method") != "equal_area_mainstream":
            msg = "UNSUITABLE_SLOPE"
            raise InputError(msg, "equal-area mainstream slope in m/km is required")
        area = positive(c, "area_km2")
        slope = positive(c, "eas_m_per_km")
        signed_lat, lon = coordinates(c, "centroid")
        lat = -signed_lat
        x = area * sqrt(slope)
        if not isfinite(x) or x <= 0:
            msg = "INVALID_INPUT"
            raise InputError(msg, "area-slope product must be finite and positive")
        shape = 1.0
        raw_shape: float | None = None
        if method == "FLAVELL_PILBARA_2000":
            length = positive(c, "mainstream_length_km")
            raw_shape = length**2 / area
            if not isfinite(raw_shape) or raw_shape <= 0:
                msg = "INVALID_INPUT"
                raise InputError(msg, "shape factor must be finite and positive")
            shape = max(raw_shape, 1.0 / raw_shape)
            if not isfinite(shape):
                msg = "INVALID_INPUT"
                raise InputError(msg, "effective shape must be finite")
        else:
            length = None
            if c.values.get("mainstream_length_km", "").strip() or "mainstream_length_km" in c.input_conversions:
                try:
                    length = positive(c, "mainstream_length_km")
                except InputError as exc:
                    run.warnings.append(f"SUPPLEMENTARY_INPUT_INVALID: {exc}")
        run.trace.update(
            area_km2=area,
            eas_m_per_km=slope,
            mainstream_length_km=length,
            latitude_signed_deg=signed_lat,
            latitude_south_deg=lat,
            longitude_east_deg=lon,
            area_sqrt_slope=x,
            shape_raw=raw_shape,
            shape_effective=shape if method == METHODS[0] else None,
        )
        sample = [
            ("area_km2", area, *SAMPLE["area_km2"]),
            ("eas_m_per_km", slope, *SAMPLE["eas_m_per_km"]),
            ("latitude_south_deg", lat, *SAMPLE["latitude_south_deg"]),
            ("longitude_east_deg", lon, *SAMPLE["longitude_east_deg"]),
            ("area_sqrt_slope", x, *SAMPLE["area_sqrt_slope"]),
        ]
        if method == METHODS[0] and length is not None and raw_shape is not None:
            sample.extend(
                [
                    ("mainstream_length_km", length, *SAMPLE["mainstream_length_km"]),
                    ("shape_raw", raw_shape, *SAMPLE["shape_raw"]),
                ]
            )
            if raw_shape < 1.0:
                run.warnings.append("SHAPE_INVERTED: source Eq. (1)-(3) uses reciprocal when L²/A < 1")
        # Rainfall is not a regression input. Supplied values are supplementary domain evidence only.
        for key, (lo, hi) in SUPPLEMENTARY.items():
            if c.values.get(key, "").strip() or key in c.input_conversions:
                try:
                    value = positive(c, key)
                    run.trace[key] = value
                    sample.append((key, value, lo, hi))
                except InputError as exc:
                    run.warnings.append(f"SUPPLEMENTARY_INPUT_INVALID: {exc}")
                if not c.values.get("rainfall_source", "").strip():
                    run.warnings.append("RAINFALL_PROVENANCE_MISSING: supplied rainfall not qualified")
            else:
                run.warnings.append(f"SUPPLEMENTARY_INPUT_MISSING: {key}; not a regression driver")
        if method == METHODS[1]:
            run.warnings.append(
                "2006_COMPARISON: 2000 preferred in §4.3; 2000 bounds used as conservative screening proxy, not independently established 2006 bounds"
            )
        exceptions = [w for name, v, lo, hi in sample if (w := bracket_warning(name, v, lo, hi)) is not None]
        run.warnings.extend(exceptions)
        if exceptions and not allow_extrapolation:
            msg = "OUTSIDE_SAMPLE"
            raise InputError(msg, "outside screening envelope; see warnings; opt-in review only")
        if exceptions:
            run.status = "EXTRAPOLATED_REVIEW"
        for ari, reg in REGRESSIONS[method].items():
            flow = reg.evaluate(x, lat, lon, shape)
            if not isfinite(flow) or flow <= 0:
                msg = "INVALID_RESULT"
                raise InputError(msg, "non-finite or non-positive regression result")
            run.flows[ari] = flow
            run.trace[f"eq_{reg.equation}"] = {
                "coefficient": reg.coefficient,
                "x_exponent": reg.x,
                "lat_exponent": reg.latitude,
                "lon_exponent": reg.longitude,
                "shape_exponent": reg.shape,
                "flow_m3s": flow,
            }
        if method == METHODS[0]:
            direct = run.flows[20]
            ratio = (13.21 / 8.74) * area**0.01
            scaled = run.flows[10] * ratio
            if not isfinite(scaled) or scaled <= 0:
                msg = "INVALID_RESULT"
                raise InputError(msg, "non-finite or non-positive scaled Q20")
            run.trace["eq_5"] = {
                "q10_m3s": run.flows[10],
                "area_ratio": ratio,
                "flow_m3s": scaled,
                "numerator_k": 13.21,
                "numerator_exponent": 0.61,
                "denominator_k": 8.74,
                "denominator_exponent": 0.60,
            }
            run.flows[20] = max(direct, scaled)
            run.trace["q20_selected_equation"] = 4 if direct >= scaled else 5
        for ari in (50, 100):
            try:
                factor, evidence = frequency_factor(method, ari, area)
            except InputError as exc:
                run.blocked[ari] = str(exc)
                continue
            final = run.flows[20] * factor
            if not isfinite(final) or final <= 0:
                msg = "INVALID_RESULT"
                raise InputError(msg, "non-finite or non-positive frequency-scaled flow")
            run.flows[ari] = final
            run.trace[f"q{ari}_factor"] = {
                **evidence,
                "factor": factor,
                "q20_m3s": run.flows[20],
                "interpolation": "log-log",
                "table": 3 if method == METHODS[0] else 4,
            }
        sequence = [run.flows[ari] for ari in ARIS if ari in run.flows]
        if any(not isfinite(v) or v <= 0 for v in sequence):
            msg = "INVALID_RESULT"
            raise InputError(msg, "non-finite or non-positive result")
        if any(b < a for a, b in pairwise(sequence)):
            msg = "NON_MONOTONIC"
            raise InputError(msg, "published regressions yielded decreasing quantiles; engineer review")
    except InputError as exc:
        run.flows.clear()
        run.status, run.reason = exc.code, str(exc)
    except (OverflowError, ZeroDivisionError, ValueError) as exc:
        run.flows.clear()
        run.status, run.reason = "INVALID_NUMERIC_RESULT", str(exc)
    return run
