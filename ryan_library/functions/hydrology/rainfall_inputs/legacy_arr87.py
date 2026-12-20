"""Evaluate saved ARR87 standard-ARI coefficients, not modern IFD or regional equations."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import date
from decimal import Decimal
from math import exp, isfinite, log
from pathlib import Path

from .qualification import Event, IFDRow, Location, Receipt

_STANDARD_ARI = (1, 2, 5, 10, 20, 50, 100)


@dataclass(frozen=True)
class ARR87Curve:
    """One archived polynomial, coefficient order A through G (constant first)."""

    ari_year: int
    coefficients: tuple[float, ...]

    def __post_init__(self) -> None:
        if type(self.ari_year) is not int or self.ari_year not in _STANDARD_ARI:
            msg = "Only published ARR87 standard ARIs are supported"
            raise ValueError(msg)
        if len(self.coefficients) != 7 or any(
            type(c) not in (float, int) or not isfinite(c) for c in self.coefficients
        ):
            msg = "Supply seven finite coefficients, constant first (A through G)"
            raise ValueError(msg)

    def intensity(self, event: Event) -> float:
        """BoM ARR87 help: ln(I in mm/h) polynomial of ln(T in hours)."""
        if event.frequency_kind != "ARI_year" or event.frequency != self.ari_year:
            msg = "Exact ARR87 ARI required, never AEP or EY"
            raise ValueError(msg)
        if not 5 <= event.duration_min <= 4320:
            msg = "Duration outside published ARR87 5 minute to 72 hour range"
            raise ValueError(msg)
        return self.intensity_at_hours(event.duration_min / 60)

    def intensity_at_hours(self, duration_hours: float) -> float:
        """Evaluate the saved ARI curve at an exact continuous duration in hours."""
        if (
            type(duration_hours) not in (int, float)
            or not isfinite(duration_hours)
            or not 5 / 60 <= duration_hours <= 72
        ):
            msg = "Duration outside published ARR87 5 minute to 72 hour range"
            raise ValueError(msg)
        x = log(duration_hours)
        log_i = 0.0
        for coefficient in reversed(self.coefficients):
            log_i = log_i * x + coefficient
        try:
            value = exp(log_i)
        except OverflowError as exc:
            msg = "Invalid ARR87 polynomial intensity"
            raise ValueError(msg) from exc
        if not isfinite(value) or value <= 0:
            msg = "Invalid ARR87 polynomial intensity"
            raise ValueError(msg)
        return value


@dataclass(frozen=True)
class ARR87Result:
    """Receipt, requested coordinate, actual node and original coefficients."""

    requested: Location
    receipt: Receipt
    curves: tuple[ARR87Curve, ...]
    rows: tuple[IFDRow, ...]
    as_of: date
    max_age_days: int
    reference_only: bool

    @property
    def status(self) -> str:
        return "reference_only" if self.reference_only else "input_checks_passed_not_engineering_approved"

    def write_manifest(self, path: Path) -> str:
        """Retain fixed-duration historical rainfall and original coefficient evidence."""
        payload = {
            "schema": "arr1987-fixed-curve-v1",
            "product": "ARR1987",
            "frequency_kind": "ARI_year",
            "spatial_basis": "point",
            "climate_adjusted": False,
            "arf_adjusted": False,
            "requested": asdict(self.requested),
            "receipt": asdict(self.receipt),
            "curves": [asdict(curve) for curve in self.curves],
            "records": [
                {
                    "event": asdict(row.event),
                    "original_value": row.value,
                    "original_unit": row.unit,
                    "depth_mm": row.depth_mm,
                    "intensity_mm_per_hour": row.intensity_mm_per_hour,
                }
                for row in self.rows
            ],
            "as_of": self.as_of.isoformat(),
            "max_age_days": self.max_age_days,
            "reference_only": self.reference_only,
            "status": self.status,
        }
        raw = (json.dumps(payload, sort_keys=True, indent=2, allow_nan=False, default=str) + "\n").encode("utf-8")
        with path.open("xb") as stream:
            stream.write(raw)
        return hashlib.sha256(raw).hexdigest()


def qualify_arr87_curves(
    curves: Sequence[ARR87Curve],
    receipt: Receipt,
    raw_path: Path,
    *,
    requested: Location,
    events: Sequence[Event],
    required_provider_version: str,
    as_of: date,
    max_age_days: int,
    reference_only: bool = False,
) -> ARR87Result:
    """Check historical node identity and exact events before evaluating curves.

    Receipt location is the displayed *sampled node*, not requested point.
    Same confirmed geographic datum required; exact half-cell ties fail closed.
    The caller transcribes/reads the actual source coefficient table and
    independently verifies it. This is not an ARR87 live response parser.
    """
    index = _qualified_curve_index(
        curves,
        receipt,
        raw_path,
        requested=requested,
        required_provider_version=required_provider_version,
        as_of=as_of,
        max_age_days=max_age_days,
        reference_only=reference_only,
    )
    if not events or len(set(events)) != len(events):
        msg = "Missing or duplicate requested ARR87 events"
        raise ValueError(msg)
    rows: list[IFDRow] = []
    for event in events:
        curve = index.get(event.frequency)
        if curve is None:
            msg = "Missing exact ARR87 ARI coefficient curve"
            raise ValueError(msg)
        row = IFDRow(event, curve.intensity(event), "mm/h")
        if not isfinite(row.depth_mm) or row.depth_mm <= 0:
            msg = "Invalid normalized ARR87 depth"
            raise ValueError(msg)
        rows.append(row)
    return ARR87Result(requested, receipt, tuple(curves), tuple(rows), as_of, max_age_days, reference_only)


def _qualified_curve_index(
    curves: Sequence[ARR87Curve],
    receipt: Receipt,
    raw_path: Path,
    *,
    requested: Location,
    required_provider_version: str,
    as_of: date,
    max_age_days: int,
    reference_only: bool,
) -> dict[float, ARR87Curve]:
    """Shared receipt and archived-node gate for both legacy curve interfaces."""
    if (receipt.dataset, receipt.source_key, receipt.data_version, receipt.provider_version, receipt.units) != (
        "ARR1987_polynomial",
        "BoM ARR87 coefficients",
        "ARR1987",
        required_provider_version,
        "ln(mm/h) coefficients A-G; ln(hours)",
    ):
        msg = "ARR87 coefficient source/version/units mismatch"
        raise ValueError(msg)
    if required_provider_version == "unversioned" and not reference_only:
        msg = "Unversioned ARR87 curves require reference-only mode"
        raise ValueError(msg)
    _verify_node(receipt.location, requested)
    receipt.verify(raw_path, as_of=as_of, max_age_days=max_age_days, reference_only=reference_only)
    index: dict[float, ARR87Curve] = {c.ari_year: c for c in curves}
    if not index or len(index) != len(curves):
        msg = "Missing or duplicate ARR87 curves"
        raise ValueError(msg)
    return index


@dataclass(frozen=True)
class ARR87ContinuousEvent:
    """An original ARI and unrounded method duration in hours, with its derivation reference."""

    duration_hours: float
    ari_year: int
    duration_source: str

    def __post_init__(self) -> None:
        if (
            type(self.duration_hours) not in (int, float)
            or not isfinite(self.duration_hours)
            or not 5 / 60 <= self.duration_hours <= 72
        ):
            msg = "Duration outside published ARR87 5 minute to 72 hour range"
            raise ValueError(msg)
        if type(self.ari_year) is not int or self.ari_year not in _STANDARD_ARI:
            msg = "Only published ARR87 standard ARIs are supported"
            raise ValueError(msg)
        if not self.duration_source.strip():
            msg = "Record method-specific duration provenance"
            raise ValueError(msg)

    @property
    def duration_min(self) -> float:
        return self.duration_hours * 60


@dataclass(frozen=True)
class ARR87ContinuousRow:
    event: ARR87ContinuousEvent
    intensity_mm_per_hour: float

    @property
    def depth_mm(self) -> float:
        return self.intensity_mm_per_hour * self.event.duration_hours


@dataclass(frozen=True)
class ARR87ContinuousResult:
    requested: Location
    receipt: Receipt
    curves: tuple[ARR87Curve, ...]
    rows: tuple[ARR87ContinuousRow, ...]
    as_of: date
    max_age_days: int
    reference_only: bool

    @property
    def status(self) -> str:
        return "reference_only" if self.reference_only else "input_checks_passed_not_engineering_approved"

    def write_manifest(self, path: Path) -> str:
        """Retain exact historical duration, ARI, source and evaluated rainfall; never overwrite."""
        payload = {
            "schema": "arr1987-continuous-curve-v1",
            "product": "ARR1987",
            "frequency_kind": "ARI_year",
            "spatial_basis": "point",
            "climate_adjusted": False,
            "arf_adjusted": False,
            "requested": asdict(self.requested),
            "receipt": asdict(self.receipt),
            "curves": [asdict(curve) for curve in self.curves],
            "records": [
                {**asdict(row), "duration_min": row.event.duration_min, "depth_mm": row.depth_mm} for row in self.rows
            ],
            "as_of": self.as_of.isoformat(),
            "max_age_days": self.max_age_days,
            "reference_only": self.reference_only,
            "status": self.status,
        }
        raw = (json.dumps(payload, sort_keys=True, indent=2, allow_nan=False, default=str) + "\n").encode("utf-8")
        with path.open("xb") as stream:
            stream.write(raw)
        return hashlib.sha256(raw).hexdigest()


def qualify_arr87_continuous_curves(
    curves: Sequence[ARR87Curve],
    receipt: Receipt,
    raw_path: Path,
    *,
    requested: Location,
    events: Sequence[ARR87ContinuousEvent],
    required_provider_version: str,
    as_of: date,
    max_age_days: int,
    reference_only: bool = False,
) -> ARR87ContinuousResult:
    """Historical PRM handoff only; no tc formula, rounding, ARF, climate or discharge."""
    index = _qualified_curve_index(
        curves,
        receipt,
        raw_path,
        requested=requested,
        required_provider_version=required_provider_version,
        as_of=as_of,
        max_age_days=max_age_days,
        reference_only=reference_only,
    )
    if not events or len({(event.duration_hours, event.ari_year) for event in events}) != len(events):
        msg = "Missing or duplicate requested ARR87 events"
        raise ValueError(msg)
    rows: list[ARR87ContinuousRow] = []
    for event in events:
        curve = index.get(event.ari_year)
        if curve is None:
            msg = "Missing exact ARR87 ARI coefficient curve"
            raise ValueError(msg)
        row = ARR87ContinuousRow(event, curve.intensity_at_hours(event.duration_hours))
        if not isfinite(row.depth_mm) or row.depth_mm <= 0:
            msg = "Invalid normalized ARR87 depth"
            raise ValueError(msg)
        rows.append(row)
    return ARR87ContinuousResult(requested, receipt, tuple(curves), tuple(rows), as_of, max_age_days, reference_only)


def _verify_node(node: Location, requested: Location) -> None:
    if node.crs != requested.crs or node.role != "point" or requested.role == "catchment":
        msg = "ARR87 request and node must use the same point datum"
        raise ValueError(msg)
    if node.geometry_sha256 is not None or requested.geometry_sha256 is not None:
        msg = "ARR87 historic IFD is a point response, not areal rainfall"
        raise ValueError(msg)
    spacing = Decimal("0.025")
    for observed, target in ((node.latitude, requested.latitude), (node.longitude, requested.longitude)):
        coordinate = Decimal(str(observed))
        if coordinate % spacing or abs(coordinate - Decimal(str(target))) >= spacing / 2:
            msg = "ARR87 displayed node is not an unambiguous nearest 0.025-degree grid point"
            raise ValueError(msg)


@dataclass(frozen=True)
class ARR87MasterInputs:
    """Six original master-chart intensities plus original skew/F2/F50.

    These are the raw source inputs, not fitted polynomial outputs or modern
    equivalent probability values. No reconstruction of ARR87 curves here.
    """

    intensities: tuple[IFDRow, ...]
    skew: float
    f2: float
    f50: float

    def __post_init__(self) -> None:
        expected = {Event(d, a, "ARI_year") for d in (60, 720, 4320) for a in (2, 50)}
        if len(self.intensities) != 6 or {row.event for row in self.intensities} != expected:
            msg = "Require six original ARR87 master-chart events (2/50 years at 1/12/72 hours)"
            raise ValueError(msg)
        if any(row.unit != "mm/h" for row in self.intensities):
            msg = "Master-chart parameters require original mm/h intensities"
            raise ValueError(msg)
        if any(type(v) not in (float, int) or not isfinite(v) for v in (self.skew, self.f2, self.f50)):
            msg = "Skew and geographical factors must be finite"
            raise ValueError(msg)
        if self.f2 <= 0 or self.f50 <= 0:
            msg = "Geographical factors must be positive"
            raise ValueError(msg)


@dataclass(frozen=True)
class ARR87MasterResult:
    requested: Location
    receipt: Receipt
    inputs: ARR87MasterInputs
    as_of: date
    max_age_days: int
    reference_only: bool

    @property
    def status(self) -> str:
        return "reference_only" if self.reference_only else "input_checks_passed_not_engineering_approved"


def qualify_arr87_master_inputs(
    inputs: ARR87MasterInputs,
    receipt: Receipt,
    raw_path: Path,
    *,
    requested: Location,
    required_provider_version: str,
    as_of: date,
    max_age_days: int,
    reference_only: bool = False,
) -> ARR87MasterResult:
    """Raw master-chart handoff only; values must be read from saved source.

    Caller checks original printed table and definitions against receipt, and
    selects the applicable regional method separately. No fitted-curve or
    modern IFD values may be substituted for these original parameters.
    """
    if (receipt.dataset, receipt.source_key, receipt.data_version, receipt.provider_version, receipt.units) != (
        "ARR1987_master_inputs",
        "BoM ARR87 raw data",
        "ARR1987",
        required_provider_version,
        "mm/h; skew,F2,F50 dimensionless",
    ):
        msg = "ARR87 raw-data source/version/units mismatch"
        raise ValueError(msg)
    if required_provider_version == "unversioned" and not reference_only:
        msg = "Unversioned ARR87 raw data require reference-only mode"
        raise ValueError(msg)
    _verify_node(receipt.location, requested)
    receipt.verify(raw_path, as_of=as_of, max_age_days=max_age_days, reference_only=reference_only)
    return ARR87MasterResult(requested, receipt, inputs, as_of, max_age_days, reference_only)
