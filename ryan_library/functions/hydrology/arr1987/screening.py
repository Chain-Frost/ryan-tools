"""Review explicitly nominated regional branches; return auditable, non-numerical records."""

from collections.abc import Mapping
from dataclasses import dataclass
from math import isfinite

from ..regional_schema import geometry_hold_evidence
from .catalogue import ARIS, METHODS, REGIONS, SOURCE, SOURCE_SHA256, VERSION

UNITS = {
    "area_km2": "km²",
    "mainstream_length_km": "km",
    "eas_m_per_km": "m/km",
    "mar_mm": "mm/year",
    "clearing_percent": "%",
}


@dataclass(frozen=True)
class Quantity:
    value: object
    unit: str


@dataclass(frozen=True)
class Review:
    catchment_id: str
    regions: tuple[str, ...]
    region_status: str
    region_evidence: str
    physical_class: str
    physical_status: str
    physical_evidence: str
    geometry_source: str
    slope_method: str
    slope_source: str
    quantities: Mapping[str, Quantity]
    mar_basis: str
    mar_source: str
    ifd_basis: str
    ifd_source: str
    ifd_qualification: str


@dataclass(frozen=True)
class Finding:
    status: str
    reason: str


@dataclass(frozen=True)
class Record:
    catchment_id: str
    method: str
    requested_frequency: int
    requested_frequency_kind: str
    source_ari_years: int | None
    nominal_aep_percent: int | None
    aep_convention: str
    source: str
    source_locator: str
    status: str
    reasons: tuple[Finding, ...]
    effective_values: dict[str, float]
    candidate_methods: tuple[str, ...]
    review: Review
    source_excerpt_sha256: str = SOURCE_SHA256
    version: str = VERSION
    flow_m3s: None = None

    def comparison_row(self) -> dict[str, str | int | None]:
        """PR #5-shaped, not a PR #5 or #20 manifest; new schema approval required."""
        return {
            "catchment_id": self.catchment_id,
            "method": self.method,
            "source_ari_years": self.source_ari_years,
            "nominal_aep_percent": self.nominal_aep_percent,
            "aep_percent": None,
            "aep_convention": self.aep_convention,
            "flow_m3s": None,
            "lower_m3s": None,
            "upper_m3s": None,
            "status": self.status,
            "reason": "; ".join(f"{f.status}: {f.reason}" for f in self.reasons),
            "warnings": "Screening only; no approved numerical method or annual-AEP conversion.",
            "source": f"{self.source}; {self.source_locator}",
            "request_id": "",
        }


def candidate_methods(regions: tuple[str, ...]) -> tuple[str, ...]:
    """List catalogue entries for declared region(s), never infer or select a method."""
    return tuple(m.identifier for m in METHODS.values() if m.region in regions)


def screen(review: Review, method_id: str, frequency: int, frequency_kind: str = "ARI_year") -> Record:  # noqa: C901 - retain the benchmarked validation and calculation order
    """Audit region, physical classification, units, sample bounds, rainfall and gates.

    The immutable source/engineering hold is never overridable by a runtime review.
    Method-specific rainfall calculation and qualification stay with PR #13.
    """
    findings: list[Finding] = []
    effective: dict[str, float] = {}

    def add(status: str, reason: str) -> None:
        findings.append(Finding(status, reason))

    method = METHODS.get(method_id)
    valid_event = type(frequency) is int and frequency_kind == "ARI_year" and frequency in ARIS
    source_ari = frequency if valid_event else None
    if not valid_event:
        add(
            "UNSUPPORTED_EVENT",
            f"Requested {frequency} {frequency_kind}; require source ARI years 2, 5, 10, 20 or 50; no 100-year extrapolation or AEP alias.",
        )
    if method is None:
        add("UNSUPPORTED_METHOD", "Unknown ARR1987 method identifier.")
    elif not method.source_available:
        add("UNSUPPORTED_METHOD", method.hold)

    if not review.catchment_id.strip():
        add("MISSING_INPUT", "Catchment ID required.")
    if (
        review.region_status != "confirmed"
        or len(review.regions) != 1
        or any(r not in REGIONS for r in review.regions)
        or not review.region_evidence.strip()
    ):
        add(
            "UNSUITABLE_REGION",
            "Require confirmed single ARR87 region for the full catchment; crossing/unknown/outside regions not assigned.",
        )
    elif method is not None and method.region != review.regions[0]:
        add("UNSUITABLE_REGION", "Nominated method is not for the confirmed region.")

    if review.physical_status != "confirmed" or not review.physical_evidence.strip():
        add(
            "UNSUITABLE_PHYSICAL_CLASS",
            "Independent rural/soil/vegetation/clearing/connectivity/storage review required.",
        )
    elif method is not None and not (
        review.physical_class == method.physical_class
        or (method.physical_class == "loam_or_laterite" and review.physical_class in ("loam", "laterite"))
    ):
        add("UNSUITABLE_PHYSICAL_CLASS", "Physical class does not match the nominated method.")

    if not review.geometry_source.strip() or not review.slope_source.strip():
        add("MISSING_INPUT", "Reviewed full-area/mainstream and slope source references required.")
    held_evidence = geometry_hold_evidence(review.geometry_source, review.slope_source)
    if held_evidence is not None:
        add("GEOMETRY_HELD", f"Upstream geometry held: {held_evidence}")
    if review.slope_method != "equal_area_mainstream":
        add("UNSUITABLE_SLOPE", "Require reviewed equal-area mainstream slope, not terrain/endpoint slope.")

    required = {"area_km2", "mainstream_length_km", "eas_m_per_km", "mar_mm"}
    if method is not None and (
        method.region in ("south_west", "wheatbelt") or any(b.field == "clearing_percent" for b in method.sample)
    ):
        required.add("clearing_percent")
    quantities: Mapping[str, Quantity] = {} if held_evidence is not None else review.quantities
    for name in sorted(required | set(quantities)):
        q = quantities.get(name)
        if name not in UNITS:
            add("INVALID_INPUT", f"Unknown quantity: {name}")
            continue
        if q is None:
            add("MISSING_INPUT", name)
            continue
        if q.unit != UNITS[name]:
            add("INVALID_INPUT", f"{name}: expected {UNITS[name]}, received {q.unit}")
            continue
        if not isinstance(q.value, (int, float)) or isinstance(q.value, bool):
            add("INVALID_INPUT", f"{name}: finite number required")
            continue
        try:
            finite = isfinite(q.value)
        except OverflowError:
            finite = False
        if not finite:
            add("INVALID_INPUT", f"{name}: finite number required")
            continue
        if name == "clearing_percent":
            valid = 0 <= q.value <= 100
        else:
            valid = q.value > 0
        if not valid:
            add("INVALID_INPUT", f"{name}: outside physical range")
            continue
        effective[name] = q.value

    if "mainstream_length_km" in effective and "eas_m_per_km" in effective:
        relief = effective["mainstream_length_km"] * effective["eas_m_per_km"]
        if isfinite(relief):
            effective["length_times_eas_m"] = relief
        else:
            add("INVALID_INPUT", "Nonfinite length-times-slope diagnostic.")

    if method is not None:
        for b in method.sample:
            x = effective.get(b.field)
            if x is not None and not b.minimum <= x <= b.maximum:
                add(
                    "OUTSIDE_SAMPLE",
                    f"{b.field}={x:g} outside conservative sample/factor-table bound [{b.minimum:g}, {b.maximum:g}].",
                )
        if method.lower_clearing_exclusive is not None:
            clearing = effective.get("clearing_percent")
            if clearing is not None and clearing <= method.lower_clearing_exclusive:
                add("UNSUITABLE_PHYSICAL_CLASS", f"Clearing must exceed {method.lower_clearing_exclusive:g}%.")
        if method.source_available and not method.sample:
            add(
                "APPLICABILITY_UNVERIFIED",
                "No verified multi-catchment applicability domain; the single source site is not a limit.",
            )

    if review.mar_basis not in ("ARR1987_chart", "manual_historical_reviewed") or not review.mar_source.strip():
        add(
            "HISTORICAL_RAINFALL_UNVERIFIED",
            "Historical catchment MAR provenance required; contemporary climatology is not a substitute.",
        )
    if (
        method is not None
        and method.family == "PRM"
        and (
            review.ifd_basis not in ("ARR1987", "manual_historical_reviewed")
            or not review.ifd_source.strip()
            or review.ifd_qualification
            not in ("input_checks_passed_not_engineering_approved", "manual_historical_reviewed")
        )
    ):
        add(
            "HISTORICAL_RAINFALL_UNVERIFIED",
            "Require archived ARR87 point IFD with PR #13 qualification or reviewed historical receipt; exact duration/event still needs requalification.",
        )
    # Never mark engineering acceptance based on a caller-supplied reference or flag.
    add("METHOD_BLOCKED", method.hold if method is not None else "No approved numerical method.")
    return Record(
        review.catchment_id,
        method_id,
        frequency,
        frequency_kind,
        source_ari,
        {2: 50, 5: 20, 10: 10, 20: 5, 50: 2}.get(source_ari or 0),
        "source ARI; nominal label only; annual AEP unverified",
        SOURCE,
        method.source_locator if method is not None else "",
        findings[0].status,
        tuple(findings),
        effective,
        candidate_methods(review.regions),
        review,
    )
