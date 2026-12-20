"""Qualify retained BoM2016 point CSVs through the existing PyRORB reader."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import asdict, dataclass, replace
from datetime import date, datetime
from decimal import Decimal
from fractions import Fraction
from importlib import import_module
from pathlib import Path
from typing import Literal, Protocol, cast

from .qualification import Event, IFDContext, IFDResult, IFDRow, Location, Receipt, normalize_ifd

_SYSTEM = "BoM Design Rainfall System (2016 methodology)"


class _Probability(Protocol):
    @property
    def label(self) -> str: ...
    @property
    def kind(self) -> str: ...
    @property
    def value(self) -> Decimal: ...


class _Table(Protocol):
    sha256: str
    source_system: str
    issued: str | None
    latitude: Decimal | None
    longitude: Decimal | None
    nearest_latitude: Decimal | None
    nearest_longitude: Decimal | None
    rainfall_unit: Literal["mm", "mm/h"]
    table_kind: Literal["ifd", "all_design"]
    probabilities: tuple[_Probability, ...]
    durations_min: tuple[int, ...]
    values: tuple[tuple[Decimal, ...], ...]
    raw_preamble: tuple[tuple[str, ...], ...]


@dataclass(frozen=True)
class BoMPointResult:
    """Point input evidence; normalized rows retain the actual sampled node."""

    normalized: IFDResult
    requested: Location
    issued_on: date
    original_labels: tuple[str, ...]

    def manifest(self) -> dict[str, object]:
        """Retain the source-echoed request, issue date and selected original labels."""
        return {
            **self.normalized.manifest(),
            "bom_csv_capture": {
                "requested": asdict(self.requested),
                "issued_on": self.issued_on.isoformat(),
                "original_labels": list(self.original_labels),
            },
        }

    def write_manifest(self, path: Path) -> str:
        """Exclusive-create deterministic JSON including the original CSV evidence."""
        raw = (json.dumps(self.manifest(), sort_keys=True, indent=2, allow_nan=False) + "\n").encode("utf-8")
        with path.open("xb") as stream:
            stream.write(raw)
        return hashlib.sha256(raw).hexdigest()


def _frequency(probability: _Probability) -> tuple[float, Literal["AEP_percent", "EY"]]:
    # Keep EY distinct. A one-in-N AEP is an exact probability, not an ARI.
    kind: Literal["AEP_percent", "EY"] = "EY" if probability.kind == "EY" else "AEP_percent"
    value = Fraction(probability.value)
    if probability.kind == "AEP_ONE_IN":
        value = 100 / value
    elif probability.kind not in ("AEP_PERCENT", "EY"):
        msg = "BoM2016 CSV handoff requires native AEP or EY, never legacy ARI"
        raise ValueError(msg)
    number = float(value)
    if Fraction(str(number)) != value:
        msg = "Probability cannot be represented exactly by the event interface"
        raise ValueError(msg)
    return number, kind


def read_bom_point_csv(  # noqa: C901 - retain the benchmarked validation and calculation order
    raw_path: Path,
    receipt: Receipt,
    required: IFDContext,
    events: Sequence[Event],
    *,
    requested: Location,
    issued_on: date,
    as_of: date,
    max_age_days: int,
    reference_only: bool = False,
) -> BoMPointResult:
    """Read one unadjusted annual BoM2016 IFD/all-design CSV, offline only.

    Required location and receipt identify the actual grid-cell centre. Supply
    the independently verified printed request echo and issue date separately.
    The source CSV does not establish its datum or whether a user altered it;
    check companion metadata and provenance before setting location_verified.
    """
    node = required.location
    if (
        required.product != "BoM2016"
        or required.spatial_basis != "point"
        or node.role != "point"
        or node.geometry_sha256 is not None
        or requested.role == "catchment"
        or requested.crs != node.crs
        or requested.geometry_sha256 is not None
        or required.data_version != "2016"
        or required.provider_version != _SYSTEM
    ):
        msg = "Require native BoM2016 annual point data and one declared geographic datum"
        raise ValueError(msg)
    raw = receipt.verify(raw_path, as_of=as_of, max_age_days=max_age_days, reference_only=reference_only)
    try:
        module = import_module("pyrorb.bom_ifd")
    except ImportError as exc:
        msg = "Use an approved PyRORB installation for offline BoM CSV intake"
        raise RuntimeError(msg) from exc
    table = cast("_Table", module.parse_bom_ifd_csv(raw, source_unit=required.source_unit))
    if table.sha256 != receipt.raw_sha256 or table.source_system != _SYSTEM:
        msg = "BoM source identity mismatch"
        raise ValueError(msg)
    actual = replace(required, source_key=f"BoM2016/CSV/{table.table_kind}", source_unit=table.rainfall_unit)
    # The upstream reader exposes metadata rows. Do not allow repeated keys to
    # overwrite a different request, date, or selected cell.
    for name in ("issued", "requested coordinate", "nearest grid cell"):
        if sum(bool(row) and row[0].strip().lower().rstrip(":") == name for row in table.raw_preamble) != 1:
            msg = f"Require one BoM {name} metadata record"
            raise ValueError(msg)
    if table.issued is None or datetime.strptime(table.issued, "%d %B %Y").date() != issued_on:
        msg = "BoM issue date mismatch"
        raise ValueError(msg)
    if issued_on > (receipt.retrieved_on or receipt.received_on):
        msg = "BoM issue date is later than source capture"
        raise ValueError(msg)
    for observed, expected in (
        (table.latitude, requested.latitude),
        (table.longitude, requested.longitude),
        (table.nearest_latitude, node.latitude),
        (table.nearest_longitude, node.longitude),
    ):
        if observed != Decimal(str(expected)):
            msg = "BoM request or nearest grid coordinate mismatch"
            raise ValueError(msg)
    for target, sampled in ((requested.latitude, node.latitude), (requested.longitude, node.longitude)):
        # BoM2016 cell centres have half-cell offset; actual provider echo
        # disambiguates exact ties, not a locally selected rounding rule.
        centre = Decimal(str(sampled))
        if abs(centre) % Decimal("0.025") != Decimal("0.0125") or abs(centre - Decimal(str(target))) > Decimal(
            "0.0125"
        ):
            msg = "BoM sample is not a nearest 0.025-degree grid-cell centre"
            raise ValueError(msg)
    rows: list[IFDRow] = []
    labels: dict[Event, str] = {}
    for column, probability in enumerate(table.probabilities):
        frequency, kind = _frequency(probability)
        for i, duration in enumerate(table.durations_min):
            event = Event(duration, frequency, kind)
            rows.append(IFDRow(event, float(table.values[i][column]), table.rainfall_unit))
            labels[event] = probability.label
    normalized = normalize_ifd(
        rows,
        receipt,
        raw_path,
        actual=actual,
        required=required,
        events=events,
        as_of=as_of,
        max_age_days=max_age_days,
        reference_only=reference_only,
    )
    return BoMPointResult(normalized, requested, issued_on, tuple(labels[row.event] for row in normalized.rows))
