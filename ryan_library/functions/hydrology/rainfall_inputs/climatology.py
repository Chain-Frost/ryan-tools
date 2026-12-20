"""Offline mean annual rainfall handoff and bounded local grid qualification.

No source acquisition, raster clipping/reprojection or climate adjustment.
A supplied annual climatology is not an ARR87 calibration period by default.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import date
from importlib import import_module
from math import isfinite
from pathlib import Path
from typing import Literal, cast

from .qualification import Location, Receipt


@dataclass(frozen=True)
class MARContext:
    """Explicit source product, averaging period and spatial basis."""

    source_key: str
    data_version: str
    provider_version: str
    source_unit: Literal["mm", "mm/year"]
    first_year: int
    last_year: int
    period_kind: Literal["fixed_calendar_years", "station_available_record"]
    spatial_basis: Literal["station", "grid_point", "catchment_mean"]
    location: Location
    station_id: str | None = None
    geometry_layer: str | None = None

    def __post_init__(self) -> None:  # noqa: C901 - retain the benchmarked validation and calculation order
        if any(not x.strip() for x in (self.source_key, self.data_version, self.provider_version)):
            msg = "MAR source and versions are required"
            raise ValueError(msg)
        if self.source_unit not in ("mm", "mm/year"):
            msg = "Annual mean rainfall units must be mm or mm/year"
            raise ValueError(msg)
        if not (
            type(self.first_year) is int and type(self.last_year) is int and 1 <= self.first_year <= self.last_year
        ):
            msg = "Explicit valid calendar year range required"
            raise ValueError(msg)
        if self.period_kind not in ("fixed_calendar_years", "station_available_record"):
            msg = "Explicit climatological period type required"
            raise ValueError(msg)
        if self.spatial_basis not in ("station", "grid_point", "catchment_mean"):
            msg = "Unknown MAR spatial basis"
            raise ValueError(msg)
        if self.spatial_basis == "station":
            if not self.station_id or not self.station_id.strip() or self.location.role != "point":
                msg = "Station MAR requires station identity and station point coordinates"
                raise ValueError(msg)
        elif self.station_id is not None or self.period_kind != "fixed_calendar_years":
            msg = "Grid MAR requires a fixed period, not station identity"
            raise ValueError(msg)
        if (self.spatial_basis == "catchment_mean") != (self.location.role == "catchment"):
            msg = "Catchment MAR requires catchment geometry identity, not a station or point proxy"
            raise ValueError(msg)
        if self.spatial_basis == "catchment_mean":
            if not self.geometry_layer or not self.geometry_layer.strip():
                msg = "Catchment MAR requires exact geometry layer identity"
                raise ValueError(msg)
        elif self.geometry_layer is not None or self.location.geometry_sha256 is not None:
            msg = "Point MAR has no catchment geometry layer"
            raise ValueError(msg)


@dataclass(frozen=True)
class MARResult:
    """Auditable candidate; no implied engineering adoption."""

    context: MARContext
    receipt: Receipt
    mean_annual_rainfall_mm_per_year: float
    reference_only: bool
    as_of: date
    max_age_days: int
    station_years_equivalent: float | None = None
    catchment_area_m2: float | None = None
    covered_area_m2: float | None = None
    geometry_layer: str | None = None

    @property
    def status(self) -> str:
        return "reference_only" if self.reference_only else "input_checks_passed_not_engineering_approved"

    @property
    def warnings(self) -> tuple[str, ...]:
        if self.station_years_equivalent is not None and self.station_years_equivalent < 30:
            return ("BoM cautions against interpreting rainfall statistics based on less than 30 years of data.",)
        return ()

    def manifest(self) -> dict[str, object]:
        """Return source-bound annual-mean evidence, never engineering approval."""
        payload = {
            **asdict(self),
            "schema": "mar-result-v1",
            "status": self.status,
            "warnings": self.warnings,
            "extraction_method": (
                "ellipsoidal_fractional_cell_area_weighted"
                if self.context.spatial_basis == "catchment_mean"
                else "declared_source_statistic"
            ),
        }
        return cast("dict[str, object]", json.loads(json.dumps(payload, default=str, allow_nan=False)))

    def write_manifest(self, path: Path) -> str:
        """Exclusive-create deterministic JSON; return the written SHA-256."""
        raw = (json.dumps(self.manifest(), sort_keys=True, indent=2, allow_nan=False) + "\n").encode("utf-8")
        with path.open("xb") as stream:
            stream.write(raw)
        return hashlib.sha256(raw).hexdigest()


def _verify(
    receipt: Receipt,
    raw_path: Path,
    actual: MARContext,
    required: MARContext,
    *,
    as_of: date,
    max_age_days: int,
    reference_only: bool,
) -> None:
    if actual != required:
        msg = "Required MAR source, period or spatial basis differs from supplied input"
        raise ValueError(msg)
    if (
        receipt.dataset,
        receipt.source_key,
        receipt.data_version,
        receipt.provider_version,
        receipt.units,
        receipt.location,
    ) != ("MAR", actual.source_key, actual.data_version, actual.provider_version, actual.source_unit, actual.location):
        msg = "MAR receipt identity or units mismatch"
        raise ValueError(msg)
    if actual.provider_version == "unversioned" and not reference_only:
        msg = "Unversioned MAR requires reference-only mode"
        raise ValueError(msg)
    if actual.last_year > as_of.year or (
        actual.period_kind == "fixed_calendar_years" and actual.last_year == as_of.year
    ):
        msg = "MAR period includes future or incomplete calendar years"
        raise ValueError(msg)
    receipt.verify(raw_path, as_of=as_of, max_age_days=max_age_days, reference_only=reference_only)


def qualify_point_mar(
    value: float,
    receipt: Receipt,
    raw_path: Path,
    *,
    actual: MARContext,
    required: MARContext,
    as_of: date,
    max_age_days: int,
    station_years_equivalent: float | None = None,
    reference_only: bool = False,
) -> MARResult:
    """Qualify a declared annual mean from an existing station/grid reader.

    No independent authentication of the entered value; caller must compare
    to the original source and verify units, period, station or grid location
    and source completeness. A station value is not a catchment mean.
    BoM station Years is equivalent months/12, not proof of complete years.
    """
    _verify(receipt, raw_path, actual, required, as_of=as_of, max_age_days=max_age_days, reference_only=reference_only)
    if actual.spatial_basis == "catchment_mean":
        msg = "Point MAR cannot stand in for catchment MAR"
        raise ValueError(msg)
    if type(value) not in (int, float) or not isfinite(value) or value < 0:
        msg = "Mean annual rainfall must be finite and nonnegative"
        raise ValueError(msg)
    if actual.spatial_basis == "station":
        if (
            station_years_equivalent is None
            or type(station_years_equivalent) not in (int, float)
            or not isfinite(station_years_equivalent)
            or not 0 < station_years_equivalent <= actual.last_year - actual.first_year + 1
        ):
            msg = "Record equivalent years of available station data"
            raise ValueError(msg)
    elif station_years_equivalent is not None:
        msg = "Station record length does not describe a grid"
        raise ValueError(msg)
    return MARResult(actual, receipt, value, reference_only, as_of, max_age_days, station_years_equivalent)


def _check_mar_files(raw_path: Path, geometry_path: Path, geometry_sha256: str | None) -> None:
    """Check closed source files and exact catchment identity before and after GIS reads."""
    # A TIFF with sidecar metadata/masks or a GeoPackage with pending WAL may
    # not be fully represented by its raw file hash.
    for path in (raw_path, geometry_path):
        sidecars = [
            path.with_name(path.name + suffix) for suffix in (".aux.xml", ".msk", ".ovr", "-wal", "-shm", "-journal")
        ]
        sidecars.extend(path.with_suffix(suffix) for suffix in (".tfw", ".tifw", ".wld", ".prj", ".xml"))
        if any(p.exists() for p in sidecars):
            msg = "Use self-contained, closed input files without sidecars"
            raise ValueError(msg)
    if hashlib.sha256(geometry_path.read_bytes()).hexdigest() != geometry_sha256:
        msg = "Catchment geometry SHA-256 mismatch"
        raise ValueError(msg)


def _require_single_catchment(path: Path, layer: str) -> None:
    """Prevent the upstream polygon reader from unioning distinct catchments."""
    fiona = import_module("fiona")
    with fiona.open(path, layer=layer) as collection:
        if collection.driver != "GPKG" or len(collection) != 1:
            msg = "MAR requires exactly one catchment feature in the selected GeoPackage layer"
            raise ValueError(msg)


def read_mar_catchment(  # noqa: C901 - retain the benchmarked validation and calculation order
    raw_path: Path,
    geometry_path: Path,
    receipt: Receipt,
    *,
    actual: MARContext,
    required: MARContext,
    as_of: date,
    max_age_days: int,
    reference_only: bool = False,
) -> MARResult:
    """Read an approved local annual-mean raster subset and weight a catchment.

    Reuses Ryan Tools #351 registration/weights; accepts one-band unrotated
    square geographic grid (GDA94/WGS84, <=10,000 cells), strictly positive
    valid pixels as required by upstream. A self-contained named GeoPackage
    (no external dependencies) is the exact hash-bound delineated geometry.
    Caller verifies native-grid clipping and annual source metadata; no
    resampling, network, arbitrary CRS assignment or partial coverage.
    """
    _verify(receipt, raw_path, actual, required, as_of=as_of, max_age_days=max_age_days, reference_only=reference_only)
    if actual.spatial_basis != "catchment_mean" or actual.location.crs not in ("EPSG:4283", "EPSG:4326"):
        msg = "MAR catchment grid requires GDA94/WGS84 catchment context"
        raise ValueError(msg)
    geometry_layer = actual.geometry_layer
    if raw_path.suffix.lower() != ".tif" or geometry_path.suffix.lower() != ".gpkg" or not geometry_layer:
        msg = "Supply a self-contained GeoTIFF and explicitly named GeoPackage layer"
        raise ValueError(msg)
    _check_mar_files(raw_path, geometry_path, actual.location.geometry_sha256)
    try:
        _require_single_catchment(geometry_path, geometry_layer)
        rasters = import_module("ryan_library.functions.hydrology.spatial_ifd_rasters")
        catchments = import_module("ryan_library.functions.hydrology.spatial_ifd_catchments")
        np = import_module("numpy")
        rio = import_module("rasterio")
    except ImportError as exc:
        msg = "Use an approved Ryan Tools #351-compatible GIS installation"
        raise RuntimeError(msg) from exc
    # Never interpret packed digital numbers as annual rainfall. An approved
    # upstream conversion must decode them and retain the original data/hash.
    with rio.open(raw_path) as dataset:
        if dataset.driver != "GTiff" or dataset.count != 1:
            msg = "MAR requires a native one-band GeoTIFF"
            raise ValueError(msg)
        if tuple(dataset.scales) != (1.0,) or tuple(dataset.offsets) != (0.0,):
            msg = "MAR grid uses scale or offset; decode explicitly before intake"
            raise ValueError(msg)
        if dataset.units[0] not in (None, "", actual.source_unit):
            msg = "Embedded MAR units differ from declared source unit"
            raise ValueError(msg)
        if any(Path(name).resolve() != raw_path.resolve() for name in dataset.files):
            msg = "MAR raster has external dependencies; retain a self-contained grid"
            raise ValueError(msg)
    # GeoTIFF must embed the native CRS; no assume_crs override.
    raster = rasters.read_reference_raster(raw_path)
    if raster.spec.crs != actual.location.crs:
        msg = "MAR grid CRS differs from catchment context"
        raise ValueError(msg)
    polygon = catchments.read_catchment_polygon(geometry_path, layer=geometry_layer, crs=actual.location.crs)
    weights = catchments.catchment_weights(raster.spec, polygon)
    selected = weights.areas_m2 > 0
    if bool(np.any(selected & ~raster.valid)):
        msg = "MAR catchment intersects NoData; no partial mean permitted"
        raise ValueError(msg)
    mean = float(np.average(raster.depths_mm[selected], weights=weights.areas_m2[selected]))
    if not isfinite(mean) or mean <= 0:
        msg = "Invalid mean annual rainfall from upstream raster"
        raise ValueError(msg)
    # The GIS reader opens files by path, not from the bytes verified at intake.
    # Reject changes or new external dependencies observed during extraction.
    _check_mar_files(raw_path, geometry_path, actual.location.geometry_sha256)
    receipt.verify(raw_path, as_of=as_of, max_age_days=max_age_days, reference_only=reference_only)
    return MARResult(
        actual,
        receipt,
        mean,
        reference_only,
        as_of,
        max_age_days,
        catchment_area_m2=float(weights.catchment_area_m2),
        covered_area_m2=float(weights.covered_area_m2),
        geometry_layer=geometry_layer,
    )
