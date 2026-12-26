"""Held Flavell (2012) Kimberley method discovery and input screening.

No coefficient evaluator, accepted screening envelope, or override is provided.
The row shape is a proposed integration sidecar, not a PR #20 run manifest.
"""

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from math import isfinite, sqrt
from pathlib import Path
from types import MappingProxyType
from typing import Protocol, cast

from .regional_schema import CATCHMENT_INPUT_UNITS, geometry_hold_evidence
from .units import Quantity as Quantity  # noqa: PLC0414 - preserve the screening module's public import

AREA = "FLAVELL_KIMBERLEY_AREA"
SLOPE = "FLAVELL_KIMBERLEY_AREA_SLOPE"
MAXIMUM = "FLAVELL_KIMBERLEY_MAX"
METHODS = (AREA, SLOPE, MAXIMUM)
ARIS = (2, 5, 10, 20, 50, 100)
NOMINAL_AEPS = (50, 20, 10, 5, 2, 1)
VERSION = "0.3.0-qualification"
TRACE_SCHEMA = "kimberley-screening-trace-v1"
RAIN_INPUT_CHECKS = "input_checks_passed_not_engineering_approved"
SOURCE = "Flavell (2012), doi:10.7158/W11-865.2012.16.1"
SOURCE_SHA256 = "757d6ccffd2d60251d12ee21ec482f67cf85c3545fe7542c12b1cceeeff06fb2"
BASIS = "partial-series GEV; source ARI; nominal AEP label only"
CALIBRATION_HOLD = "No accepted calibration envelope or joint-support policy is registered."
HOLD = "Applicability policy, historical rainfall qualification, independent review and engineering acceptance pending."
UNITS = MappingProxyType(
    {
        **{name: CATCHMENT_INPUT_UNITS[name] for name in ("area_km2", "mainstream_length_km", "eas_m_per_km")},
        "latitude_deg": "degree",
        "longitude_deg": "degree",
    }
)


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
    receipt_sha256: str
    review_reference: str
    manifest_sha256: str = ""
    qualification_status: str = ""
    sampled_latitude_deg: float | None = None
    sampled_longitude_deg: float | None = None
    provider_version: str = ""


@dataclass(frozen=True)
class Review:
    catchment_id: str
    quantities: Mapping[str, Quantity]
    geometry_reference: str
    slope_method: str
    datum: str
    region: str
    region_reference: str
    physical_class: str
    physical_reference: str
    rainfall: Rainfall | None = None
    slope_reference: str = ""
    geometry_region: str = ""
    geometry_region_reference: str = ""
    geometry_held: bool = False

    @property
    def has_held_geometry(self) -> bool:
        """Honor an explicit disposition as well as legacy provenance text."""
        return self.geometry_held or geometry_hold_evidence(self.geometry_reference, self.slope_reference) is not None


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
    source_locator: str
    status: str
    findings: tuple[Finding, ...]
    diagnostics: tuple[tuple[str, float], ...]
    rainfall_required: bool | None
    geometry_reference: str
    region_reference: str
    physical_reference: str
    rainfall_receipt_sha256: str
    input_snapshot_json: str
    source_sha256: str = SOURCE_SHA256
    version: str = VERSION
    flow_m3s: None = None

    def comparison_row(self) -> dict[str, str | int | None]:
        """PR #5/#23-shaped held sidecar, not an accepted report manifest."""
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
            "warnings": "Screening only; evidence references are not independently authenticated.",
            "source": f"{SOURCE}; {self.source_locator}",
            "request_id": "",
        }

    def trace_json(self) -> str:
        """Deterministic, local-only evidence; no receipt authentication implied."""
        payload: dict[str, object] = {
            "schema": TRACE_SCHEMA,
            "version": self.version,
            "source_sha256": self.source_sha256,
            "requested_frequency": _snapshot_value(self.requested_frequency),
            "requested_frequency_kind": self.requested_frequency_kind,
            "source_locator": self.source_locator,
            "rainfall_required": self.rainfall_required,
            "declared_inputs": cast("dict[str, object]", json.loads(self.input_snapshot_json)),
            "diagnostics": dict(self.diagnostics),
            "findings": [{"status": f.status, "reason": f.reason} for f in self.findings],
            "result": self.comparison_row(),
        }
        return json.dumps(payload, sort_keys=True, ensure_ascii=False, indent=2, allow_nan=False) + "\n"

    @property
    def trace_sha256(self) -> str:
        """Fingerprint exact UTF-8 trace bytes, not independent proof of source validity."""
        return hashlib.sha256(self.trace_json().encode("utf-8")).hexdigest()

    def write_trace(self, path: Path) -> str:
        """Exclusive-create a private trace; never overwrite or submit evidence."""
        raw = self.trace_json().encode("utf-8")
        with path.open("xb") as stream:
            stream.write(raw)
        return hashlib.sha256(raw).hexdigest()


def _snapshot_value(value: object) -> str | int | float | bool | dict[str, str] | None:
    """Retain scalar declarations, explicitly describe unsupported values without repr()."""
    if value is None or isinstance(value, (str, bool)):
        return value
    if isinstance(value, int):
        if value.bit_length() > 4096:
            return {"integer_hex": hex(value)}
        return value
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


def _input_snapshot(review: Review, *, held: bool) -> str:
    rain = review.rainfall
    rainfall: dict[str, object] | None = None
    if rain is not None and not held:
        rainfall = {
            "depth": _quantity_snapshot(rain.depth, "mm"),
            "edition": rain.edition,
            "duration_min": _snapshot_value(rain.duration_min),
            "ari_years": _snapshot_value(rain.ari_years),
            "probability_kind": rain.probability_kind,
            "spatial_basis": rain.spatial_basis,
            "adjustment": rain.adjustment,
            "latitude_deg": _snapshot_value(rain.latitude_deg),
            "longitude_deg": _snapshot_value(rain.longitude_deg),
            "datum": rain.datum,
            "raw_receipt_sha256": rain.receipt_sha256,
            "manifest_sha256": rain.manifest_sha256,
            "qualification_status": rain.qualification_status,
            "review_reference": rain.review_reference,
            "sampled_latitude_deg": _snapshot_value(rain.sampled_latitude_deg),
            "sampled_longitude_deg": _snapshot_value(rain.sampled_longitude_deg),
            "provider_version": rain.provider_version,
        }
    payload: dict[str, object] = {
        "catchment_id": review.catchment_id,
        "quantities": {}
        if held
        else {name: _quantity_snapshot(q, UNITS.get(name)) for name, q in review.quantities.items()},
        "geometry_reference": review.geometry_reference,
        "slope_reference": review.slope_reference,
        "geometry_region": review.geometry_region,
        "geometry_region_reference": review.geometry_region_reference,
        "geometry_held": held,
        "slope_method": review.slope_method,
        "datum": review.datum,
        "region": review.region,
        "region_reference": review.region_reference,
        "physical_class": review.physical_class,
        "physical_reference": review.physical_reference,
        "rainfall": rainfall,
    }
    return json.dumps(payload, sort_keys=True, ensure_ascii=False, allow_nan=False)


def _finite(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        result = float(value)
    except OverflowError:
        return None
    return result if isfinite(result) else None


def _digest(value: str) -> bool:
    return len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def screen(review: Review, method: str, frequency: int, frequency_kind: str = "ARI_year") -> Record:  # noqa: C901 - retain the benchmarked validation and calculation order
    """Check nominated method and event; always return a held, non-numerical record."""
    findings: list[Finding] = []
    values: dict[str, float] = {}

    def add(status: str, reason: str) -> None:
        findings.append(Finding(status, reason))

    valid_method = method in METHODS
    valid_event = type(frequency) is int and frequency_kind == "ARI_year" and frequency in ARIS
    event = ARIS.index(frequency) if valid_event else None
    if not valid_method:
        add("UNSUPPORTED_METHOD", "Unknown Flavell Kimberley method identifier.")
    if not valid_event:
        add("UNSUPPORTED_EVENT", "Require source ARI years 2, 5, 10, 20, 50 or 100; no AEP alias.")
    locator = ""
    required: bool | None = None
    if valid_method and event is not None:
        if method == AREA:
            locator = f"p.8 eq {14 + event}"
        elif method == SLOPE:
            locator = f"p.8 eq {20 + event}"
        else:
            locator = f"pp.8-9 eqs {14 + event}, {20 + event}; section 5.4"
        required = method != SLOPE or frequency >= 10

    if not review.catchment_id.strip() or not review.geometry_reference.strip():
        add("MISSING_INPUT", "Stable catchment ID and reviewed full-catchment geometry reference required.")
    if not review.datum.strip() or review.slope_method != "equal_area_mainstream":
        add("APPLICABILITY_UNVERIFIED", "Require datum and reviewed equal-area mainstream slope definition.")
    if review.region not in ("northern_kimberley", "central_kimberley", "southeastern_kimberley"):
        add("OUTSIDE_APPLICABILITY", "Nominated region is not within the proposed rugged Kimberley scope.")
    if not review.region_reference.strip():
        add("APPLICABILITY_UNVERIFIED", "Full-catchment geographic review reference required.")
    if review.physical_class != "rugged_inland" or not review.physical_reference.strip():
        add("APPLICABILITY_UNVERIFIED", "Independent physical review of rugged inland suitability required.")

    held = review.has_held_geometry
    if held:
        add("GEOMETRY_HELD", "Upstream geometry held or region conflict; no enrichment permitted.")
    quantities: Mapping[str, Quantity] = {} if held else review.quantities
    for name in sorted(set(UNITS) | set(quantities)):
        quantity = quantities.get(name)
        if name not in UNITS:
            add("INVALID_INPUT", f"Unknown geometry quantity: {name}.")
            continue
        if quantity is None:
            add("MISSING_INPUT", name)
            continue
        value = quantity.value_in(UNITS[name])
        if value is None:
            add("INVALID_INPUT", f"{name}: require finite value in {UNITS[name]}.")
            continue
        if name == "latitude_deg":
            valid = -90 <= value < 0
        elif name == "longitude_deg":
            valid = 0 < value <= 180
        else:
            valid = value > 0
        if not valid:
            add("INVALID_INPUT", f"{name}: invalid signed coordinate or nonpositive physical quantity.")
            continue
        values[name] = float(value)

    area = values.get("area_km2")
    length = values.get("mainstream_length_km")
    slope = values.get("eas_m_per_km")
    if area is not None and slope is not None:
        composite = area * sqrt(slope)
        if isfinite(composite) and composite > 0:
            values["area_sqrt_eas"] = composite
        else:
            add("INVALID_INPUT", "Nonfinite or underflowed area-slope diagnostic.")
    if area is not None and length is not None:
        shape = length * length / area
        if isfinite(shape) and shape > 0:
            values["shape_l2_over_a"] = shape
        else:
            add("INVALID_INPUT", "Nonfinite or underflowed shape diagnostic.")

    rain = None if held else review.rainfall
    receipt = rain.receipt_sha256 if rain is not None else ""
    if required:
        if held:
            add("RAINFALL_UNAVAILABLE", "No rainfall enrichment of held geometry.")
        elif rain is None:
            add("RAINFALL_UNAVAILABLE", "Event-specific historical rainfall receipt required.")
        else:
            depth = rain.depth.value_in("mm")
            if depth is None or depth <= 0:
                add("INVALID_INPUT", "Require finite positive rainfall depth in mm.")
            elif (
                rain.edition != "ARR1987"
                or type(rain.duration_min) is not int
                or rain.duration_min != 1440
                or type(rain.ari_years) is not int
                or rain.ari_years != frequency
                or rain.probability_kind != "ARI_year"
                or rain.spatial_basis != "centroid_point"
                or rain.adjustment != "baseline"
                or not rain.datum.strip()
                or rain.datum != review.datum
                or "latitude_deg" not in values
                or "longitude_deg" not in values
                or _finite(rain.latitude_deg) != values.get("latitude_deg")
                or _finite(rain.longitude_deg) != values.get("longitude_deg")
            ):
                add("RAINFALL_SOURCE_MISMATCH", "Require matching historical centroid point 1440-minute ARI depth.")
            elif not _digest(receipt) or not _digest(rain.manifest_sha256) or not rain.review_reference.strip():
                add("RAINFALL_UNAVAILABLE", "Require raw and qualification manifest hashes and review reference.")
            elif rain.qualification_status != RAIN_INPUT_CHECKS:
                add("RAINFALL_UNAVAILABLE", "Reference-only or unverified historical rainfall is not qualified input.")
            else:
                values["declared_rainfall_depth_mm"] = float(depth)

    if valid_method:
        add("METHOD_NOT_QUALIFIED", HOLD)
        add("APPLICABILITY_UNVERIFIED", CALIBRATION_HOLD)
        if method == MAXIMUM:
            add("PAIR_UNAVAILABLE", "Both component flows are held; no diagnostic maximum.")
    return Record(
        review.catchment_id,
        method,
        frequency,
        frequency_kind,
        frequency if event is not None else None,
        NOMINAL_AEPS[event] if event is not None else None,
        locator,
        "METHOD_NOT_QUALIFIED" if valid_method and valid_event else findings[0].status,
        tuple(findings),
        tuple(sorted(values.items())),
        required,
        review.geometry_reference,
        review.region_reference,
        review.physical_reference,
        receipt,
        _input_snapshot(review, held=held),
    )


def review_from_geometry_row(
    row: Mapping[str, str],
    *,
    region: str,
    region_reference: str,
    physical_class: str,
    physical_reference: str,
) -> Review:
    """Map PR #33's reviewed export; never infer Kimberley classification from its region field."""
    geometry = row.get("geometry_source", "")
    slope = row.get("slope_source", "")
    original_region = row.get("region", "")
    crs = row.get("coordinate_crs", "")
    held = (
        geometry_hold_evidence(geometry, slope) is not None
        or not geometry.strip()
        or not slope.strip()
        or crs != "EPSG:4326"
        or row.get("slope_method") != "equal_area_mainstream"
        or original_region not in ("", "other")
    )
    fields = {
        "area_km2": "area_km2",
        "mainstream_length_km": "mainstream_length_km",
        "eas_m_per_km": "eas_m_per_km",
        "latitude_deg": "centroid_lat_deg",
        "longitude_deg": "centroid_lon_deg",
    }
    quantities: dict[str, Quantity] = {}
    if not held:
        for name, column in fields.items():
            raw = row.get(column, "")
            if raw.strip():
                try:
                    value: object = float(raw)
                except ValueError:
                    value = raw
                quantities[name] = Quantity(value, UNITS[name])
    return Review(
        catchment_id=row.get("catchment_id", ""),
        quantities=quantities,
        geometry_reference=geometry,
        slope_method=row.get("slope_method", ""),
        datum=crs,
        region=region,
        region_reference=region_reference,
        physical_class=physical_class,
        physical_reference=physical_reference,
        slope_reference=slope,
        geometry_region=original_region,
        geometry_region_reference=row.get("region_evidence", ""),
        geometry_held=held,
    )


class _Location(Protocol):
    @property
    def latitude(self) -> float: ...
    @property
    def longitude(self) -> float: ...
    @property
    def crs(self) -> str: ...
    @property
    def role(self) -> str: ...


class _Receipt(Protocol):
    @property
    def dataset(self) -> str: ...
    @property
    def source_key(self) -> str: ...
    @property
    def data_version(self) -> str: ...
    @property
    def provider_version(self) -> str: ...
    @property
    def raw_sha256(self) -> str: ...
    @property
    def location(self) -> _Location: ...


class _Event(Protocol):
    @property
    def duration_hours(self) -> float: ...
    @property
    def ari_year(self) -> int: ...


class _CurveRow(Protocol):
    @property
    def event(self) -> _Event: ...
    @property
    def depth_mm(self) -> float: ...


class HistoricalCurveResult(Protocol):
    """Structural boundary matching PR #32 ARR87ContinuousResult, without importing its branch."""

    @property
    def requested(self) -> _Location: ...
    @property
    def receipt(self) -> _Receipt: ...
    @property
    def rows(self) -> Sequence[_CurveRow]: ...
    @property
    def status(self) -> str: ...
    def write_manifest(self, path: Path) -> str: ...


def rainfall_from_curve_result(
    result: HistoricalCurveResult, manifest_path: Path, *, review_reference: str
) -> tuple[Rainfall, ...]:
    """Consume an upstream result, not curves or a new source reader; keep source node distinct."""
    request = result.requested
    receipt = result.receipt
    node = receipt.location
    if (
        request.role != "centroid"
        or node.role != "point"
        or request.crs != node.crs
        or request.crs not in ("EPSG:4326", "EPSG:4283", "EPSG:7844")
        or receipt.dataset != "ARR1987_polynomial"
        or receipt.source_key != "BoM ARR87 coefficients"
        or receipt.data_version != "ARR1987"
        or not receipt.provider_version.strip()
        or not _digest(receipt.raw_sha256)
        or result.status not in (RAIN_INPUT_CHECKS, "reference_only")
        or not review_reference.strip()
    ):
        msg = "Require reviewed historical centroid curve result and source identity"
        raise ValueError(msg)
    for location in (request, node):
        if not (
            _finite(location.latitude) is not None
            and _finite(location.longitude) is not None
            and -90 < location.latitude < 0
            and 0 < location.longitude <= 180
        ):
            msg = "Require finite signed southern/eastern coordinates"
            raise ValueError(msg)
    entries: list[Rainfall] = []
    seen: set[int] = set()
    for row in result.rows:
        ari = row.event.ari_year
        depth = _finite(row.depth_mm)
        if (
            type(ari) is not int
            or ari not in ARIS
            or ari in seen
            or row.event.duration_hours != 24
            or depth is None
            or depth <= 0
        ):
            msg = "Require unique supported source ARIs at exactly 24 hours"
            raise ValueError(msg)
        seen.add(ari)
        entries.append(
            Rainfall(
                depth=Quantity(depth, "mm"),
                edition="ARR1987",
                duration_min=1440,
                ari_years=ari,
                probability_kind="ARI_year",
                spatial_basis="centroid_point",
                adjustment="baseline",
                latitude_deg=request.latitude,
                longitude_deg=request.longitude,
                datum=request.crs,
                receipt_sha256=receipt.raw_sha256,
                review_reference=review_reference,
                qualification_status=result.status,
                sampled_latitude_deg=node.latitude,
                sampled_longitude_deg=node.longitude,
                provider_version=receipt.provider_version,
            )
        )
    if not entries:
        msg = "No historical rainfall events"
        raise ValueError(msg)
    # PR #32 writes the original provenance manifest. Check its returned byte identity,
    # not the scientific validity of the result or the transcribed coefficients.
    if manifest_path.exists():
        raise FileExistsError(manifest_path)
    digest = result.write_manifest(manifest_path)
    if not _digest(digest) or hashlib.sha256(manifest_path.read_bytes()).hexdigest() != digest:
        msg = "Historical manifest digest mismatch"
        raise ValueError(msg)
    return tuple(replace(entry, manifest_sha256=digest) for entry in entries)


def screen_events(review: Review, rainfall: Sequence[Rainfall] = ()) -> tuple[Record, ...]:
    """All six published events, all three held methods, stable event-major order."""
    if review.rainfall is not None:
        msg = "Supply batch rainfall separately from the single-event review"
        raise ValueError(msg)
    indexed: dict[int, Rainfall] = {}
    if not review.has_held_geometry:
        for entry in rainfall:
            ari = entry.ari_years
            if type(ari) is not int or ari not in ARIS or ari in indexed:
                msg = "Duplicate or unsupported historical rainfall event"
                raise ValueError(msg)
            indexed[ari] = entry
    return tuple(screen(replace(review, rainfall=indexed.get(ari)), method, ari) for ari in ARIS for method in METHODS)
