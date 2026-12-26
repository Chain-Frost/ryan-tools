"""Experimental Flavell Wheatbelt diagnostics. No discharge evaluator or approval override."""

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass, replace
from fractions import Fraction
from itertools import pairwise
from math import isfinite, sqrt
from pathlib import Path
from typing import cast

from .regional_schema import CATCHMENT_INPUT_UNITS, geometry_hold_evidence
from .units import Quantity as Quantity  # noqa: PLC0414 - preserve the screening module's public import

METHOD = "FLAVELL_WHEATBELT_2012"
ARIS = (2, 5, 10, 20, 50, 100)
GEOMETRY = (
    ("area_km2", CATCHMENT_INPUT_UNITS["area_km2"], 0.13, 6840),
    ("mainstream_length_km", CATCHMENT_INPUT_UNITS["mainstream_length_km"], 0.495, 234),
    ("eas_m_per_km", CATCHMENT_INPUT_UNITS["eas_m_per_km"], 0.83, 40.33),
    ("latitude_deg", "degree", -33.90, -28.34),
    ("longitude_deg", "degree", 114.62, 119.16),
)
DERIVED: dict[str, tuple[float, float]] = {"shape_l2_over_a": (1.43, 8.01), "area_sqrt_eas": (0.83, 6506)}
RAIN_LIMITS = {720: (72.2, 85.7), 1440: (89.8, 108.8)}
MIN_CLEARING = 75
SOURCE = "Flavell (2012), doi:10.7158/W11-865.2012.16.1"
BASIS = "partial-series GEV; source ARI; nominal AEP label only"
VERSION = "0.3.0-qualification"
TRACE_SCHEMA = "wheatbelt-screening-trace-v1"
RAIN_INPUT_CHECKS = "input_checks_passed_not_engineering_approved"
GEOGRAPHIC_CRSS = ("EPSG:4326", "EPSG:4283", "EPSG:7844")
SOURCE_SHA256 = "757d6ccffd2d60251d12ee21ec482f67cf85c3545fe7542c12b1cceeeff06fb2"


@dataclass(frozen=True)
class Rainfall:
    depth: Quantity
    edition: str
    duration_min: int
    ari_years: int
    probability_kind: str
    spatial_basis: str
    adjustment: str
    latitude_deg: float
    longitude_deg: float
    datum: str
    grid_reference: str
    receipt_sha256: str
    review_reference: str
    qualification_status: str = "declared_only"
    provider_version: str = ""
    sampled_latitude_deg: float | None = None
    sampled_longitude_deg: float | None = None
    sampled_datum: str = ""
    manifest_sha256: str = ""


@dataclass(frozen=True)
class Review:
    catchment_id: str
    geometry: Mapping[str, Quantity]
    geometry_reference: str
    slope_method: str
    datum: str
    region: str
    soil: str
    clearing: tuple[Quantity, Quantity, Quantity]  # agricultural, other, unknown
    history: str
    storage: str
    physical_reference: str
    rainfall: tuple[Rainfall, ...] = ()
    geometry_held: bool = False
    slope_reference: str = ""


@dataclass(frozen=True)
class Finding:
    status: str
    reason: str


@dataclass(frozen=True)
class Record:
    catchment_id: str
    method: str
    source_ari_years: int | None
    nominal_aep_percent: int | None
    source_locator: str
    status: str
    findings: tuple[Finding, ...]
    diagnostics: tuple[tuple[str, float], ...]
    evidence_references: tuple[str, ...]
    rainfall_receipt_hashes: tuple[str, ...]
    requested_frequency: int
    requested_frequency_kind: str
    input_snapshot_json: str
    rainfall_evidence: tuple[Rainfall, ...] = ()
    source_sha256: str = SOURCE_SHA256
    version: str = VERSION
    flow_m3s: None = None

    def comparison_row(self) -> dict[str, str | int | None]:
        """Proposed held sidecar; not an accepted PR #20 manifest."""
        return {
            "catchment_id": self.catchment_id,
            "method": self.method,
            "source_ari_years": self.source_ari_years,
            "nominal_aep_percent": self.nominal_aep_percent,
            "aep_percent": None,
            "aep_convention": BASIS,
            "flow_m3s": None,
            "lower_m3s": None,
            "upper_m3s": None,
            "status": self.status,
            "reason": "; ".join(f"{f.status}: {f.reason}" for f in self.findings),
            "warnings": "Proposed screening only; evidence references not authenticated; no engineering approval.",
            "source": f"{SOURCE}; {self.source_locator}",
            "request_id": "",
        }

    def trace_json(self) -> str:
        """Deterministic local evidence for a held result, not a verified source manifest."""
        payload: dict[str, object] = {
            "schema": TRACE_SCHEMA,
            "producer_version": self.version,
            "source_sha256": self.source_sha256,
            "requested_frequency": _snapshot_value(self.requested_frequency),
            "requested_frequency_kind": self.requested_frequency_kind,
            "source_locator": self.source_locator,
            "declared_inputs": cast("dict[str, object]", json.loads(self.input_snapshot_json)),
            "diagnostics": dict(self.diagnostics),
            "findings": [{"status": f.status, "reason": f.reason} for f in self.findings],
            "evidence_references": self.evidence_references,
            "rainfall_receipt_hashes": self.rainfall_receipt_hashes,
            "accepted_rainfall_declarations": [_rainfall_snapshot(r) for r in self.rainfall_evidence],
            "result": self.comparison_row(),
        }
        return json.dumps(payload, sort_keys=True, ensure_ascii=False, indent=2, allow_nan=False) + "\n"

    @property
    def trace_sha256(self) -> str:
        """Fingerprint trace bytes; this does not authenticate underlying evidence."""
        return hashlib.sha256(self.trace_json().encode("utf-8")).hexdigest()

    def write_trace(self, path: Path) -> str:
        """Write a new private trace only; never overwrite or make a network request."""
        raw = self.trace_json().encode("utf-8")
        with path.open("xb") as stream:
            stream.write(raw)
        return hashlib.sha256(raw).hexdigest()


def _snapshot_value(value: object) -> str | int | float | bool | dict[str, str] | None:
    if value is None or isinstance(value, (str, bool)):
        return value
    if isinstance(value, int):
        return {"integer_hex": hex(value)} if value.bit_length() > 4096 else value
    if isinstance(value, float):
        return value if isfinite(value) else {"nonfinite_float": str(value)}
    return {"unsupported_type": type(value).__name__}


def _quantity_snapshot(quantity: Quantity, unit: str | None) -> dict[str, object]:
    declared = quantity.supplied or quantity
    snapshot: dict[str, object] = {"value": _snapshot_value(declared.value), "unit": declared.unit}
    if unit is not None and quantity.unit != unit and (value := quantity.value_in(unit)) is not None:
        snapshot["effective"] = {"value": _snapshot_value(value), "unit": unit}
    elif quantity.supplied is not None:
        snapshot["effective"] = {"value": _snapshot_value(quantity.value), "unit": quantity.unit}
    return snapshot


def _rainfall_snapshot(rain: Rainfall) -> dict[str, object]:
    return {
        "depth": _quantity_snapshot(rain.depth, "mm"),
        "edition": rain.edition,
        "duration_min": _snapshot_value(rain.duration_min),
        "ari_years": _snapshot_value(rain.ari_years),
        "probability_kind": rain.probability_kind,
        "spatial_basis": rain.spatial_basis,
        "adjustment": rain.adjustment,
        "requested_latitude_deg": _snapshot_value(rain.latitude_deg),
        "requested_longitude_deg": _snapshot_value(rain.longitude_deg),
        "requested_datum": rain.datum,
        "sampled_latitude_deg": _snapshot_value(rain.sampled_latitude_deg),
        "sampled_longitude_deg": _snapshot_value(rain.sampled_longitude_deg),
        "sampled_datum": rain.sampled_datum,
        "grid_reference": rain.grid_reference,
        "raw_receipt_sha256": rain.receipt_sha256,
        "manifest_sha256": rain.manifest_sha256,
        "provider_version": rain.provider_version,
        "qualification_status": rain.qualification_status,
        "review_reference": rain.review_reference,
    }


def _input_snapshot(review: Review, *, held: bool) -> str:
    # A held geometry must not be enriched, even in the local diagnostic trace.
    geometry_units = {name: unit for name, unit, *_ in GEOMETRY}
    geometry = {} if held else {k: _quantity_snapshot(q, geometry_units.get(k)) for k, q in review.geometry.items()}
    rainfall = [] if held else [_rainfall_snapshot(r) for r in review.rainfall]
    payload: dict[str, object] = {
        "catchment_id": review.catchment_id,
        "geometry_held": held,
        "geometry_reference": review.geometry_reference,
        "slope_reference": review.slope_reference,
        "slope_method": review.slope_method,
        "datum": review.datum,
        "geometry": geometry,
        "region": review.region,
        "soil": review.soil,
        "clearing_agricultural_other_unknown": [_quantity_snapshot(q, "%") for q in review.clearing],
        "history": review.history,
        "storage": review.storage,
        "physical_reference": review.physical_reference,
        "rainfall": rainfall,
    }
    return json.dumps(payload, sort_keys=True, ensure_ascii=False, allow_nan=False)


def _number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        number = float(value)
    except OverflowError:
        return None
    return number if isfinite(number) else None


def _digest(value: str) -> bool:
    return len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def _valid_node(rain: Rainfall) -> bool:
    """Sanity-check declared sampled coordinates; #32 owns nearest-node validation."""
    lat = _number(rain.sampled_latitude_deg)
    lon = _number(rain.sampled_longitude_deg)
    return lat is not None and lon is not None and -90 < lat < 0 and 0 < lon <= 180


def _rainfall_coherence(entries: tuple[Rainfall, ...]) -> tuple[Finding, ...]:
    """Flag inconsistent accepted declarations; never repair or interpolate depths."""
    findings: list[Finding] = []
    identities = {
        (r.provider_version, r.sampled_latitude_deg, r.sampled_longitude_deg, r.sampled_datum) for r in entries
    }
    if len(identities) > 1:
        findings.append(Finding("RAINFALL_COHERENCE_REVIEW", "Mixed historical provider versions or sampled nodes."))
    depths: dict[tuple[int, int], float] = {}
    for rain in entries:
        value = rain.depth.value_in("mm")
        if value is not None:
            depths[(rain.duration_min, rain.ari_years)] = value
    ordered = [depths[(720, ari)] for ari in (2, 5, 10, 20, 50) if (720, ari) in depths]
    if any(right < left for left, right in pairwise(ordered)):
        findings.append(Finding("RAINFALL_COHERENCE_REVIEW", "Declared 12-hour depths decrease with source ARI."))
    short = depths.get((720, 50))
    long = depths.get((1440, 50))
    if short is not None and long is not None and long < short:
        findings.append(Finding("RAINFALL_COHERENCE_REVIEW", "Declared 24-hour 50-ARI depth is below 12-hour depth."))
    return tuple(findings)


def required_rainfall_events(frequency: int, frequency_kind: str = "ARI_year") -> tuple[tuple[int, int], ...]:
    """Return (duration_min, source_ari_years) requests; never convert to annual AEP.

    The rare events need the Q20 anchor, not a 50/100-year regression depth.
    The additional 50-year depths are proposed sample-screening context only.
    No receipt acquisition, numerical evaluation or engineering approval.
    """
    if type(frequency) is not int or frequency_kind != "ARI_year" or frequency not in ARIS:
        msg = "Require a supported original source ARI in years."
        raise ValueError(msg)
    return ((720, min(frequency, 20)), (720, 50), (1440, 50))


def screen(review: Review, method: str, frequency: int, frequency_kind: str = "ARI_year") -> Record:  # noqa: C901 - retain the benchmarked validation and calculation order
    """Check declared inputs under a proposed policy; every request remains held."""
    findings: list[Finding] = []
    values: dict[str, float] = {}

    def add(status: str, reason: str) -> None:
        findings.append(Finding(status, reason))

    valid_event = type(frequency) is int and frequency_kind == "ARI_year" and frequency in ARIS
    event = ARIS.index(frequency) if valid_event else None
    if method != METHOD:
        add("UNSUPPORTED_METHOD", "Require the distinct Wheatbelt method; no fallback.")
    if event is None:
        add("UNSUPPORTED_EVENT", "Require original source ARI years, not annual AEP.")
    if not all(x.strip() for x in (review.catchment_id, review.geometry_reference, review.datum)):
        add("MISSING_INPUT", "Catchment ID, reviewed geometry reference and coordinate datum required.")
    if review.datum not in GEOGRAPHIC_CRSS:
        add("INVALID_GEOMETRY", "Use an explicit supported geographic CRS, not an unreviewed datum alias.")
    held = review.geometry_held or geometry_hold_evidence(review.geometry_reference, review.slope_reference) is not None
    if held:
        add("GEOMETRY_HELD", "Upstream geometry held; do not enrich it with candidate geometry or rainfall.")
    if review.slope_method != "equal_area_mainstream":
        add("INVALID_GEOMETRY", "Require equal-area mainstream slope.")
    if not review.physical_reference.strip() or review.region != "reviewed_wheatbelt":
        add("REGION_REVIEW", "Full-catchment regional and physical evidence required; location alone insufficient.")
    for name, state, accepted_state in (
        ("SOIL", review.soil, "reviewed_loam"),
        ("STORAGE", review.storage, "reviewed_representative"),
        ("HISTORY", review.history, "reviewed_comparable"),
    ):
        if state != accepted_state:
            add(f"{name}_REVIEW" if state != "incompatible" else f"UNSUITABLE_{name}", "Physical review required.")

    fractions = [q.value_in("%") for q in review.clearing]
    if len(fractions) != 3 or any(v is None or not 0 <= v <= 100 for v in fractions):
        add("INVALID_CLEARING", "Require three nonnegative finite percentages in [0,100].")
    else:
        ag, other, unknown = (Fraction(str(q.value)) for q in review.clearing)
        if ag + other + unknown != 100:
            add("INVALID_CLEARING", "Declared disjoint percentages must sum to 100; no inferred area tolerance.")
        else:
            values.update(clearing_min_percent=float(ag), clearing_max_percent=float(ag + unknown))
            if ag + unknown < MIN_CLEARING:
                add("UNSUITABLE_CLEARING", "Even maximum possible agricultural clearing is below 75%.")
            elif ag < MIN_CLEARING:
                add("CLEARING_REVIEW", "Unclassified land straddles the source threshold.")

    for name, unit, lo, hi in GEOMETRY:
        q = None if held else review.geometry.get(name)
        v = q.value_in(unit) if q is not None else None
        if v is None or (name == "latitude_deg" and not -90 <= v < 0) or (name != "latitude_deg" and v <= 0):
            add("INVALID_GEOMETRY", f"{name}: require finite valid {unit}.")
            continue
        if name == "longitude_deg" and v > 180:
            add("INVALID_GEOMETRY", "Longitude must be positive east degrees within 180.")
            continue
        values[name] = float(v)
        if not lo <= v <= hi:
            add("SAMPLE_REVIEW", f"{name} outside printed marginal; no automatic tolerance or region inference.")
    area = values.get("area_km2")
    length = values.get("mainstream_length_km")
    slope = values.get("eas_m_per_km")
    if area is not None:
        derived: list[tuple[str, float, float, float]] = []
        if length is not None:
            derived.append(("shape_l2_over_a", length * length / area, *DERIVED["shape_l2_over_a"]))
        if slope is not None:
            derived.append(("area_sqrt_eas", area * sqrt(slope), *DERIVED["area_sqrt_eas"]))
        for name, value, lo, hi in derived:
            if not isfinite(value) or value <= 0:
                add("INVALID_GEOMETRY", f"{name} is nonfinite or nonpositive.")
            else:
                values[name] = value
                if not lo <= value <= hi:
                    add("SAMPLE_REVIEW", f"{name} outside printed marginal; rounding and joint support require review.")

    hashes: list[str] = []
    references = [review.geometry_reference, review.slope_reference, review.physical_reference]
    accepted: list[Rainfall] = []
    if method == METHOD and event is not None and not held:
        required = required_rainfall_events(frequency, frequency_kind)
        for duration, ari in required:
            matches = [r for r in review.rainfall if r.duration_min == duration and r.ari_years == ari]
            if len(matches) != 1:
                add("RAINFALL_REVIEW", f"Require exactly one {duration}-min {ari}-ARI receipt.")
                continue
            rain = matches[0]
            depth = rain.depth.value_in("mm")
            if (
                depth is None
                or depth <= 0
                or type(rain.duration_min) is not int
                or type(rain.ari_years) is not int
                or rain.edition != "ARR1987"
                or rain.probability_kind != "ARI_year"
                or rain.spatial_basis != "centroid_point"
                or rain.adjustment != "baseline"
                or not rain.datum.strip()
                or rain.datum != review.datum
                or "latitude_deg" not in values
                or "longitude_deg" not in values
                or _number(rain.latitude_deg) != values["latitude_deg"]
                or _number(rain.longitude_deg) != values["longitude_deg"]
                or not rain.grid_reference.strip()
                or not _digest(rain.receipt_sha256)
                or not rain.review_reference.strip()
                or rain.qualification_status != RAIN_INPUT_CHECKS
                or not rain.provider_version.strip()
                or rain.provider_version == "unversioned"
                or not _digest(rain.manifest_sha256)
                or rain.sampled_datum != rain.datum
                or not _valid_node(rain)
            ):
                add("RAINFALL_REVIEW", f"Unverified or mismatched {duration}-min {ari}-ARI declared receipt.")
                continue
            values[f"rain_{duration}min_{ari}ari_mm"] = float(depth)
            hashes.append(rain.receipt_sha256)
            accepted.append(rain)
            references.extend((rain.grid_reference, rain.review_reference))
            if ari == 50:
                lo, hi = RAIN_LIMITS[duration]
                if not lo <= depth <= hi:
                    add("SAMPLE_REVIEW", f"{duration}-min 50-ARI depth outside printed marginal.")
    if method == METHOD and event is not None and frequency >= 50:
        add("GROWTH_HELD", "Q20 anchor and Table 7 interpolation not qualified; no growth evaluation.")
    coherence = _rainfall_coherence(tuple(accepted))
    findings.extend(coherence)
    locator = f"p.10 eq {26 + event}" if method == METHOD and event is not None else ""
    add("METHOD_NOT_QUALIFIED", "Independent source, physical, rainfall, rights and engineering gates remain open.")
    return Record(
        review.catchment_id,
        method,
        frequency if event is not None else None,
        (50, 20, 10, 5, 2, 1)[event] if event is not None else None,
        locator,
        "METHOD_NOT_QUALIFIED" if method == METHOD and event is not None else findings[0].status,
        tuple(findings),
        tuple(sorted(values.items())),
        tuple(references),
        tuple(hashes),
        frequency,
        frequency_kind,
        _input_snapshot(review, held=held),
        tuple(accepted),
    )


def screen_events(review: Review) -> tuple[Record, ...]:
    """Stable six-event held batch for a single catchment; no shared manifest claim."""
    records = tuple(screen(review, METHOD, ari) for ari in ARIS)
    accepted: dict[tuple[int, int], Rainfall] = {}
    for record in records:
        for rain in record.rainfall_evidence:
            accepted[(rain.duration_min, rain.ari_years)] = rain
    coherence = _rainfall_coherence(tuple(accepted.values()))
    return tuple(
        replace(record, findings=record.findings + tuple(f for f in coherence if f not in record.findings))
        for record in records
    )
