"""Read an approved bounded native BoM2016 grid set over one full catchment.

No download, mosaic, rerouting, resampling, ARF or climate adjustment.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import date
from decimal import Decimal
from importlib import import_module
from math import isclose
from pathlib import Path
from typing import cast

from ...file_verification import sha256_file
from .qualification import Event, IFDContext, IFDRow, Receipt

SOURCE_KEY = "BoM2016/ASCII/point-depth"
SYSTEM = "BoM Design Rainfall System (2016 methodology)"
# Original projection member verified in Ryan Tools #351/test-data #6.
PROJECTION_SHA256 = "2a908cb3e9616f9597a64dfb1b9726ed597b3c33eee8e1e7b633a8088c3d3202"
_STANDARD_MINUTES = frozenset(
    (
        1,
        2,
        3,
        4,
        5,
        10,
        15,
        20,
        25,
        30,
        45,
        60,
        90,
        120,
        180,
        270,
        360,
        540,
        720,
        1080,
        1440,
        1800,
        2160,
        2880,
        4320,
        5760,
        7200,
        8640,
        10080,
    )
)
# Explicit annual AEP columns only. Do not decode rounded EY/ARI aliases from the code.
_AEP_CODES = {
    50: "50000",
    20: "20000",
    10: "10000",
    5: "05000",
    2: "02000",
    1: "01000",
    0.5: "00500",
    0.2: "00200",
    0.1: "00100",
    0.05: "00050",
}


@dataclass(frozen=True)
class NativeGridSource:
    """One exact event, original native ASCII file and its source receipt."""

    event: Event
    path: Path
    receipt: Receipt


@dataclass(frozen=True)
class NativeGridRegistration:
    north_lat: str
    west_lon: str
    rows: int
    cols: int
    spacing_degrees: str
    crs: str


@dataclass(frozen=True)
class NativeGridResult:
    """Candidate catchment mean of *point* design depths, never ARF-adjusted."""

    context: IFDContext
    capture_id: str
    geometry_layer: str
    geometry_provenance: str
    projection_sha256: str
    registration: NativeGridRegistration
    catchment_area_m2: float
    covered_area_m2: float
    contributing_cells: int
    rows: tuple[IFDRow, ...]
    receipts: tuple[Receipt, ...]
    as_of: date
    max_age_days: int
    reference_only: bool

    def manifest(self) -> dict[str, object]:
        records = [
            {
                "event": asdict(row.event),
                "native_filename": _filename(row.event),
                "receipt": asdict(receipt),
                "catchment_mean_point_depth_mm": row.depth_mm,
                "intensity_mm_per_hour": row.intensity_mm_per_hour,
            }
            for row, receipt in zip(self.rows, self.receipts, strict=True)
        ]
        payload = {
            "schema_version": 1,
            "context": asdict(self.context),
            "capture_id": self.capture_id,
            "geometry_layer": self.geometry_layer,
            "geometry_provenance": self.geometry_provenance,
            "projection_sha256": self.projection_sha256,
            "registration": asdict(self.registration),
            "catchment_area_m2": self.catchment_area_m2,
            "covered_area_m2": self.covered_area_m2,
            "contributing_cells": self.contributing_cells,
            "as_of": self.as_of,
            "max_age_days": self.max_age_days,
            "reference_only": self.reference_only,
            "status": "reference_only" if self.reference_only else "input_checks_passed_not_engineering_approved",
            "records": records,
        }
        return cast("dict[str, object]", json.loads(json.dumps(payload, default=str)))

    def write_manifest(self, path: Path) -> str:
        raw = (json.dumps(self.manifest(), sort_keys=True, indent=2, allow_nan=False) + "\n").encode("utf-8")
        with path.open("xb") as stream:
            stream.write(raw)
        return hashlib.sha256(raw).hexdigest()


def _filename(event: Event) -> str:
    if event.frequency_kind != "AEP_percent" or event.frequency not in _AEP_CODES:
        msg = "Native grid requires an explicitly supported annual AEP, not EY or ARI"
        raise ValueError(msg)
    if event.duration_min not in _STANDARD_MINUTES:
        msg = "Native grid requires a standard BoM duration"
        raise ValueError(msg)
    return f"catchment_depth_{event.duration_min}min_{_AEP_CODES[event.frequency]}aep.txt.asc"


def _sha(path: Path) -> str:
    return sha256_file(path)


def _check_closed(path: Path) -> None:
    # Reject auxiliary files that could change interpretation without changing
    # original raster/geometry bytes; original common projection is separate.
    sidecars = [path.with_name(path.name + s) for s in (".aux.xml", ".msk", ".ovr", "-wal", "-shm", "-journal")]
    sidecars.extend(path.with_suffix(s) for s in (".prj", ".wld", ".tfw", ".xml"))
    if any(p.exists() for p in sidecars):
        msg = "Native input must be self-contained without sidecars"
        raise ValueError(msg)


def read_bom_catchment_grids(  # noqa: C901 - retain the benchmarked validation and calculation order
    sources: Sequence[NativeGridSource],
    required: IFDContext,
    events: Sequence[Event],
    *,
    capture_id: str,
    projection_path: Path,
    geometry_path: Path,
    geometry_layer: str,
    geometry_provenance: str,
    as_of: date,
    max_age_days: int,
    reference_only: bool = False,
) -> NativeGridResult:
    """Qualify a single approved capture set of original native depth grids.

    Source metadata, original archive membership and the acquisition set must
    be independently attested, not inferred from renamed files. The geometry
    hash identifies the entire named layer; the location's coordinates are
    an operator-declared catchment anchor, not a point extraction.
    """
    if (
        required.product,
        required.source_key,
        required.data_version,
        required.provider_version,
        required.source_unit,
        required.spatial_basis,
        required.location.crs,
    ) != ("BoM2016", SOURCE_KEY, "2016", SYSTEM, "mm", "catchment_mean_point_depth", "EPSG:4283"):
        msg = "Require native GDA94 BoM2016 catchment mean of unadjusted point depths"
        raise ValueError(msg)
    if not capture_id.strip() or not geometry_layer.strip() or not geometry_provenance.strip():
        msg = "Explicit capture set, geometry layer and provenance required"
        raise ValueError(msg)
    if geometry_path.suffix.lower() != ".gpkg" and not (reference_only and geometry_path.suffix.lower() == ".json"):
        msg = "Use one closed GeoPackage, or original public Esri JSON for reference-only replay"
        raise ValueError(msg)
    if not events or len(set(events)) != len(events):
        msg = "Required events must be nonempty and unique"
        raise ValueError(msg)
    for event in events:
        _filename(event)
    by_event = {item.event: item for item in sources}
    if len(by_event) != len(sources) or set(by_event) != set(events):
        msg = "Missing, extra or duplicate native grid events"
        raise ValueError(msg)
    ordered = tuple(by_event[event] for event in events)
    # Same reviewed acquisition set/date metadata for all original members.
    if len({(item.receipt.retrieved_on, item.receipt.received_on) for item in ordered}) != 1:
        msg = "Mixed capture dates; select one reviewed acquisition set"
        raise ValueError(msg)
    for item in ordered:
        if item.path.name != _filename(item.event):
            msg = "Native filename duration/AEP mismatch"
            raise ValueError(msg)
        r = item.receipt
        if (r.dataset, r.source_key, r.data_version, r.provider_version, r.units, r.location) != (
            "IFD",
            required.source_key,
            required.data_version,
            required.provider_version,
            required.source_unit,
            required.location,
        ):
            msg = "Native grid receipt source/version/unit/location mismatch"
            raise ValueError(msg)
        _check_closed(item.path)
        r.verify(item.path, as_of=as_of, max_age_days=max_age_days, reference_only=reference_only)
    if projection_path.suffix.lower() != ".prj" or _sha(projection_path) != PROJECTION_SHA256:
        msg = "Unqualified native BoM GDA94 projection member"
        raise ValueError(msg)
    _check_closed(geometry_path)
    if _sha(geometry_path) != required.location.geometry_sha256:
        msg = "Catchment geometry SHA-256 mismatch"
        raise ValueError(msg)
    registration, areas, rows = _read_grids(ordered, geometry_path, geometry_layer, capture_id)
    # The actual reader opens file paths; recheck identities after reading.
    if _sha(geometry_path) != required.location.geometry_sha256 or _sha(projection_path) != PROJECTION_SHA256:
        msg = "Geometry or projection changed during read"
        raise ValueError(msg)
    for item in ordered:
        _check_closed(item.path)
        if _sha(item.path) != item.receipt.raw_sha256:
            msg = "Native source changed during read"
            raise ValueError(msg)
    _check_closed(geometry_path)
    return NativeGridResult(
        required,
        capture_id,
        geometry_layer,
        geometry_provenance,
        PROJECTION_SHA256,
        registration,
        *areas,
        rows,
        tuple(item.receipt for item in ordered),
        as_of,
        max_age_days,
        reference_only,
    )


def _read_grids(  # noqa: C901 - retain the benchmarked validation and calculation order
    ordered: tuple[NativeGridSource, ...], geometry_path: Path, geometry_layer: str, capture_id: str
) -> tuple[NativeGridRegistration, tuple[float, float, int], tuple[IFDRow, ...]]:
    """Delegate native grid interpretation and full-polygon weighting to #351."""
    try:
        rasters = import_module("ryan_library.functions.hydrology.spatial_ifd_rasters")
        catchments = import_module("ryan_library.functions.hydrology.spatial_ifd_catchments")
        grids = import_module("ryan_library.functions.hydrology.spatial_ifd")
        rio = import_module("rasterio")
        fiona = import_module("fiona")
        np = import_module("numpy")
    except ImportError as exc:
        msg = "Use an approved Ryan Tools #351-compatible GIS installation"
        raise RuntimeError(msg) from exc
    with fiona.open(geometry_path, layer=geometry_layer) as collection:
        if collection.driver not in ("GPKG", "ESRIJSON") or len(collection) != 1:
            msg = "Geometry layer must contain one full catchment feature"
            raise ValueError(msg)
    polygon = catchments.read_catchment_polygon(geometry_path, layer=geometry_layer, crs="EPSG:4283")
    source = grids.IFDSource(("BoM", "Native reference"), capture_id, "EPSG:4283")
    registration: NativeGridRegistration | None = None
    weights = None
    rows: list[IFDRow] = []
    for item in ordered:
        with rio.open(item.path) as ds:
            if ds.driver != "AAIGrid" or ds.count != 1 or ds.nodata != -9999:
                msg = "Expected original native one-band ASCII grid with -9999 NoData"
                raise ValueError(msg)
            if tuple(ds.scales) != (1.0,) or tuple(ds.offsets) != (0.0,) or ds.units[0] not in (None, "", "mm"):
                msg = "Unexpected native grid units, scales or offsets"
                raise ValueError(msg)
            if any(Path(name).resolve() != item.path.resolve() for name in ds.files):
                msg = "Native raster has external dependencies"
                raise ValueError(msg)
        reference = rasters.read_reference_raster(item.path, assume_crs="EPSG:4283")
        spec = reference.spec
        if (
            spec.crs != "EPSG:4283"
            or spec.spacing != Decimal("0.025")
            or abs(spec.north_lat) % spec.spacing != Decimal("0.0125")
            or abs(spec.west_lon) % spec.spacing != Decimal("0.0125")
        ):
            msg = "Native grid is not registered to the GDA94 BoM2016 grid"
            raise ValueError(msg)
        current = NativeGridRegistration(
            str(spec.north_lat), str(spec.west_lon), spec.rows, spec.cols, str(spec.spacing), spec.crs
        )
        if registration is None:
            registration = current
            weights = catchments.catchment_weights(spec, polygon)
        if current != registration or weights is None:
            msg = "All event grids must have exactly identical native registration"
            raise ValueError(msg)
        if bool(np.any((weights.areas_m2 > 0) & ~reference.valid)):
            msg = "Catchment intersects NoData; partial means are prohibited"
            raise ValueError(msg)
        grid = grids.SpatialIFDGrid(
            spec, source, item.event.duration_min, item.event.frequency, reference.depths_mm, 0, 0
        )
        rows.append(IFDRow(item.event, float(weights.mean_depth(grid)), "mm"))
    if registration is None or weights is None:
        msg = "No native rainfall grids"
        raise ValueError(msg)
    total, covered = float(weights.catchment_area_m2), float(weights.covered_area_m2)
    count = int(np.count_nonzero(weights.areas_m2 > 0))
    if total <= 0 or not isclose(total, covered, rel_tol=1e-6) or count <= 0:
        msg = "Native catchment area closure failed"
        raise ValueError(msg)
    return registration, (total, covered, count), tuple(rows)
