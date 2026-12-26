"""Flavell 2012 §7.4 Table 11 and §7.5. Review inputs only, never approve a flow."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from math import isfinite, sqrt
from typing import Self

from .regional_schema import CATCHMENT_INPUT_UNITS, InputConversion, geometry_hold_evidence
from .units import Quantity

SLOPE = "GF-L12-S"
NO_SLOPE = "GF-L12-N"
SAMPLE = {
    "area_km2": (0.261, 27.8),
    "mainstream_length_km": (0.93, 12.24),
    "shape": (2.09, 5.39),
    "eas_m_per_km": (3.97, 17.49),
    "area_sqrt_eas": (0.94, 55.39),
}
ARIS = (2, 5, 10, 20, 50, 100)


@dataclass(frozen=True)
class Review:
    catchment_id: str
    area_km2: float
    mainstream_length_km: float
    geometry_reference: str
    region: str
    physical_class: str
    physical_reference: str
    eas_m_per_km: float | None = None
    slope_method: str = ""
    slope_reference: str = ""
    missing_slope_reason: str = ""
    geometry_held: bool = False
    input_conversions: Mapping[str, InputConversion] = field(default_factory=dict[str, InputConversion])

    @classmethod
    def from_quantities(
        cls,
        catchment_id: str,
        *,
        area: Quantity,
        mainstream_length: Quantity,
        geometry_reference: str,
        region: str,
        physical_class: str,
        physical_reference: str,
        eas: Quantity | None = None,
        slope_method: str = "",
        slope_reference: str = "",
        missing_slope_reason: str = "",
        geometry_held: bool = False,
    ) -> Self:
        """Build a Leinster screening input from explicitly labelled quantities.

        Area and mainstream length use the geometry reference. If supplied,
        equal-area slope uses the slope reference. Values convert to km², km
        and m/km before screening, with supplied values retained in
        `input_conversions`. A missing slope remains `None`. Invalid units,
        non-finite values and missing references for supplied quantities raise
        ValueError.
        """
        conversions: dict[str, InputConversion] = {}

        def normalise(name: str, quantity: Quantity, source: str) -> float:
            try:
                if not source.strip():
                    msg = "a source reference is required"
                    raise ValueError(msg)
                target = CATCHMENT_INPUT_UNITS[name]
                converted = quantity.to(target)
                effective = converted.value_in(target)
                original = converted.supplied or quantity
                supplied = original.value_in(original.unit)
                if effective is None or supplied is None:
                    msg = "invalid supplied or effective quantity"
                    raise ValueError(msg)
            except ValueError as exc:
                msg = f"{name}: {exc}"
                raise ValueError(msg) from exc
            conversions[name] = InputConversion(supplied, original.unit, effective, target, source)
            return effective

        return cls(
            catchment_id=catchment_id,
            area_km2=normalise("area_km2", area, geometry_reference),
            mainstream_length_km=normalise("mainstream_length_km", mainstream_length, geometry_reference),
            geometry_reference=geometry_reference,
            region=region,
            physical_class=physical_class,
            physical_reference=physical_reference,
            eas_m_per_km=normalise("eas_m_per_km", eas, slope_reference) if eas is not None else None,
            slope_method=slope_method,
            slope_reference=slope_reference,
            missing_slope_reason=missing_slope_reason,
            geometry_held=geometry_held,
            input_conversions=conversions,
        )


@dataclass(frozen=True)
class Record:
    review: Review
    method: str
    ari_years: int
    findings: tuple[str, ...]
    raw_shape: float | None
    area_sqrt_eas: float | None
    equation: int | None
    flow_m3s: None = None


def _within(value: float, lower: float, upper: float) -> bool:
    return type(value) in (int, float) and lower <= value <= upper and isfinite(value)


def screen(review: Review, method: str, ari_years: int) -> Record:  # noqa: C901 - retain the benchmarked validation and calculation order
    """Apply conservative marginal checks without rounding or switching regressions."""
    reasons: list[str] = []
    equation = None
    if method not in (SLOPE, NO_SLOPE):
        reasons.append("UNSUPPORTED_METHOD")
    if type(ari_years) is not int or ari_years not in ARIS:
        reasons.append("UNSUPPORTED_EVENT")
    if not reasons:
        equation = (32 if method == SLOPE else 38) + ARIS.index(ari_years)
    if (
        not review.catchment_id.strip()
        or not review.geometry_reference.strip()
        or review.geometry_held
        or geometry_hold_evidence(review.geometry_reference, review.slope_reference) is not None
    ):
        reasons.append("GEOMETRY_HELD")
    if review.physical_class != "representative_incised_channel" or not review.physical_reference.strip():
        reasons.append("PHYSICAL_REVIEW")
    if review.region != "leinster":
        reasons.append("REGION_REVIEW")
    area = review.area_km2
    length = review.mainstream_length_km
    slope = review.eas_m_per_km
    shape = composite = None
    if not _within(area, *SAMPLE["area_km2"]):
        reasons.append("AREA_REVIEW")
    if not _within(length, *SAMPLE["mainstream_length_km"]):
        reasons.append("LENGTH_REVIEW")
    if not any(item in reasons for item in ("AREA_REVIEW", "LENGTH_REVIEW", "GEOMETRY_HELD")):
        shape = length**2 / area
        if not _within(shape, *SAMPLE["shape"]):
            reasons.append("SHAPE_REVIEW")
    if slope is None:
        if (
            method != NO_SLOPE
            or not review.missing_slope_reason.strip()
            or review.slope_method
            or review.slope_reference
        ):
            reasons.append("MISSING_SLOPE_EVIDENCE")
    else:
        if method == NO_SLOPE or review.missing_slope_reason:
            reasons.append("SLOPE_CONFLICT")
        if (
            not _within(slope, *SAMPLE["eas_m_per_km"])
            or review.slope_method != "equal_area_mainstream"
            or not review.slope_reference.strip()
        ):
            reasons.append("SLOPE_REVIEW")
        elif shape is not None:
            composite = area * sqrt(slope)
            if not _within(composite, *SAMPLE["area_sqrt_eas"]):
                reasons.append("COMPOSITE_REVIEW")
    reasons.append("METHOD_NOT_QUALIFIED")
    return Record(review, method, ari_years, tuple(reasons), shape, composite, equation)
