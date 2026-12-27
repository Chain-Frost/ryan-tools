"""Read a coarse hydraulic snapshot and export a new PO placement trial bundle."""

import csv
import json
import re
from collections import Counter
from collections.abc import Generator, Iterable
from contextlib import AbstractContextManager, contextmanager
from dataclasses import asdict, dataclass, replace
from functools import partial
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import ClassVar, Protocol

import fiona
import numpy as np
from numpy.typing import NDArray
from pyproj import CRS, Transformer
from shapely import transform
from shapely.errors import ShapelyError
from shapely.geometry import LineString, box, mapping, shape
from shapely.geometry.base import BaseGeometry
from shapely.strtree import STRtree

from ...functions.file_publication import staged_new_output
from ...functions.tuflow.po_placement import (
    Placement,
    VectorSample,
    check_line_orientation,
    place_section,
)
from ...functions.tuflow.po_vector_units import validate_vector_threshold
from .po_placement_config import LayerSource, PoPlacementConfig

StationKey = tuple[str, str]
Properties = dict[str, str | float | int | None]
_REGISTER_FIELDS = ("channel_id", "station_id", "label")
_COMMENT_WIDTH = 250
_NATIVE_FIELDS = {"Type": "str:20", "Label": "str:30", "Comment": f"str:{_COMMENT_WIDTH}"}
_COMMENT_SEPARATOR = " / "
_REVIEW_COMMENT_PREFIX = "REVIEW REQUIRED | "
_QA_FIELDS = {
    "channel_id": "str",
    "station_id": "str",
    "label": "str",
    "run_id": "str",
    "time_hours": "float",
    "vector_source": "str",
    "vector_units": "str",
    "east": "float",
    "north": "float",
    "mean_magnitude": "float",
    "sample_positions": "int",
    "valid_positions": "int",
    "wet_positions": "int",
    "contributing_cells": "int",
    "crossing_positions": "int",
    "crossing_valid": "int",
    "crossing_wet": "int",
    "crossing_cells": "int",
    "crossing_wet_cells": "int",
    "crossing_directional": "int",
    "crossing_reverse": "int",
    "crossing_oblique": "int",
    "crossing_net_normal_fraction": "float",
    "coverage": "float",
    "coherence": "float",
    "min_depth_m": "float",
    "min_vector_magnitude": "float",
    "bearing_deg": "float",
    "length_m": "float",
    "tangent_dot": "float",
    "left_normal_dot": "float",
    "outcome": "str",
    "reason": "str",
    "warnings": "str",
}


class PoDirectionReader(Protocol):
    """Snapshot sampling and audit metadata used by the GIS workflow."""

    time_units: ClassVar[str]

    @property
    def time(self) -> float: ...
    @property
    def vector_source(self) -> str: ...
    @property
    def vector_units(self) -> str: ...
    @property
    def crs(self) -> CRS: ...
    @property
    def pytuflow_version(self) -> str: ...
    @property
    def bounds(self) -> tuple[float, float, float, float]: ...
    @property
    def cell_count(self) -> int: ...
    def sample(self, x: float, y: float) -> VectorSample | None: ...
    def support_id(self, x: float, y: float) -> int | None: ...


@dataclass(frozen=True, slots=True)
class SiteResult:
    """Placement at one persistent station identity."""

    key: StationKey
    geometry: Placement
    label: str | None


@dataclass(frozen=True, slots=True)
class PoPlacementReport:
    """Trial status and locations of published output, if requested."""

    results: tuple[SiteResult, ...]
    candidate: Path | None
    qa: Path | None
    register: Path | None
    manifest: Path | None
    read_gis_po: str | None

    @property
    def counts(self) -> Counter[str]:
        """Counts of accepted, review-required and rejected stations."""
        return Counter(result.geometry.outcome for result in self.results)


def _open_reader(config: PoPlacementConfig) -> AbstractContextManager[PoDirectionReader]:
    from ...functions.tuflow.po_vector_reader import open_po_vector_reader

    return open_po_vector_reader(config.xmdf, config.mesh, time=config.time_hours, result_crs=config.result_crs)


def _identity(value: object, field: str, context: str) -> str:
    if not isinstance(value, str | int) or isinstance(value, bool) or not str(value).strip():
        msg = f"Missing or invalid {field} in {context}"
        raise ValueError(msg)
    result = str(value).strip()
    if any(ord(character) < 32 for character in result):
        msg = f"Invalid control character in {field} in {context}"
        raise ValueError(msg)
    return result


@contextmanager
def _open_source(source: LayerSource, required_fields: tuple[str, ...]) -> Generator[fiona.Collection]:
    if source.layer not in fiona.listlayers(source.path):
        msg = f"Named layer {source.layer!r} does not exist in {source.path}"
        raise ValueError(msg)
    with fiona.open(source.path, mode="r", layer=source.layer, enabled_drivers=["GPKG"]) as layer:
        missing = set(required_fields).difference(layer.schema["properties"])
        if missing:
            msg = f"Missing fields {sorted(missing)} in {source.path} >> {source.layer}"
            raise ValueError(msg)
        yield layer


def read_po_geometries(
    source: LayerSource,
    fields: tuple[str, ...],
    target_crs: CRS,
    *,
    feature_type: str | None = None,
) -> dict[tuple[str, ...], BaseGeometry | None]:
    """Read named PO workflow features by persistent fields, preserving vertex order during reprojection."""
    required = (*fields, "Type") if feature_type is not None and "Type" not in fields else fields
    geometries: dict[tuple[str, ...], BaseGeometry | None] = {}
    with _open_source(source, required) as layer:
        if not layer.crs_wkt:
            msg = f"Unknown layer CRS in {source.path} >> {source.layer}"
            raise ValueError(msg)
        crs = CRS.from_wkt(layer.crs_wkt)
        if crs.to_epsg() is None and crs.name.lower() in {"unknown", "undefined", "unnamed"}:
            msg = f"Unknown layer CRS in {source.path} >> {source.layer}"
            raise ValueError(msg)
        reproject = None
        if not crs.equals(target_crs, ignore_axis_order=True):
            reproject = Transformer.from_crs(crs, target_crs, always_xy=True, allow_ballpark=False)
        selected_rows = (
            (index, row)
            for index, row in enumerate(layer, start=1)
            if feature_type is None or row.properties["Type"] == feature_type
        )
        for index, row in selected_rows:
            context = f"{source.path} >> {source.layer}, input row {index}"
            key = tuple(_identity(row.properties[field], field, context) for field in fields)
            if key in geometries:
                msg = f"Duplicate persistent ID {key} in {context}"
                raise ValueError(msg)
            geometry = row.geometry
            if geometry is None:
                geometries[key] = None
                continue
            try:
                feature = shape(geometry)
            except (ShapelyError, TypeError, ValueError):
                geometries[key] = None
                continue
            if reproject is not None:
                feature = transform(feature, partial(_project_xy, transformer=reproject))
            geometries[key] = feature
    if not geometries:
        msg = f"No features in {source.path} >> {source.layer}"
        raise ValueError(msg)
    return geometries


def _project_xy(coordinates: NDArray[np.float64], *, transformer: Transformer) -> NDArray[np.float64]:
    east, north = transformer.transform(coordinates[:, 0].tolist(), coordinates[:, 1].tolist())
    return np.asarray((east, north), dtype=np.float64).T


def _label(value: object, context: str) -> str:
    label = _identity(value, "Label", context)
    if value != label or len(label) > 30:
        msg = f"Label must be text of 1-30 characters without surrounding whitespace in {context}"
        raise ValueError(msg)
    return label


def _prior_labels(config: PoPlacementConfig) -> tuple[dict[StationKey, str], dict[str, StationKey]]:
    register: dict[StationKey, str] = {}
    mapped: dict[str, StationKey] = {}
    if config.prior_register is not None:
        with config.prior_register.open(newline="", encoding="utf-8-sig") as stream:
            reader = csv.DictReader(stream)
            if tuple(reader.fieldnames or ()) != _REGISTER_FIELDS:
                msg = f"Unexpected label register columns: {config.prior_register}"
                raise ValueError(msg)
            for row in reader:
                context = f"{config.prior_register}:{reader.line_num}"
                if set(row) != set(_REGISTER_FIELDS):
                    msg = f"Invalid label register row: {context}"
                    raise ValueError(msg)
                station = (
                    _identity(row["channel_id"], "channel_id", context),
                    _identity(row["station_id"], "station_id", context),
                )
                label = _label(row["label"], context)
                key = label.casefold()
                if station in register or key in mapped:
                    msg = f"Conflicting historical PO station or label {station}: {label!r} in {context}"
                    raise ValueError(msg)
                register[station] = label
                mapped[key] = station
    return register, mapped


def _label_inputs(config: PoPlacementConfig) -> tuple[dict[StationKey, str], set[int]]:
    register, mapped = _prior_labels(config)
    existing: dict[str, str] = {}
    for source in config.existing_po:
        with _open_source(source, ("Label",)) as layer:
            for index, feature in enumerate(layer, start=1):
                context = f"{source.path} >> {source.layer}, input row {index}"
                label = _label(feature.properties["Label"], context)
                key = label.casefold()
                if key in existing:
                    msg = f"Conflicting existing PO labels {existing[key]!r} and {label!r} in {context}"
                    raise ValueError(msg)
                station = mapped.get(key)
                if station is not None:
                    comment = feature.properties.get("Comment")
                    if (
                        label != register[station]
                        or feature.properties.get("Type") != "Q_"
                        or feature.geometry is None
                        or shape(feature.geometry).geom_type != "LineString"
                        or not isinstance(comment, str)
                        or len(comment) >= _COMMENT_WIDTH
                        or tuple(comment.removeprefix(_REVIEW_COMMENT_PREFIX).split(_COMMENT_SEPARATOR)) != station
                    ):
                        msg = f"Conflicting historical PO label {label!r} for station {station}: {context}"
                        raise ValueError(msg)
                existing[key] = label
    return register, _reserve_project_ids(set(existing.values()) | set(register.values()))


def _reserve_project_ids(labels: Iterable[str]) -> set[int]:
    pattern = re.compile(r"[A-Z0-9]{4}_([0-9]+)", re.IGNORECASE | re.ASCII)
    reserved_ids: dict[int, str] = {}
    for label in sorted(labels):
        match = pattern.fullmatch(label)
        if match is not None:
            number = int(match[1])
            if number < 1 or number in reserved_ids:
                msg = f"Conflicting or invalid project-wide numeric PO ID in {label!r}"
                raise ValueError(msg)
            reserved_ids[number] = label
    return set(reserved_ids)


def _allocate_labels(
    placements: dict[StationKey, Placement], prefix: str, register: dict[StationKey, str], reserved_ids: set[int]
) -> tuple[SiteResult, ...]:
    results: list[SiteResult] = []
    next_number = 1
    for key, placement in sorted(placements.items()):
        label = register.get(key)
        if placement.line is not None and label is None:
            while next_number in reserved_ids:
                next_number += 1
            label = f"{prefix}_{next_number:03d}"
            register[key] = label
            next_number += 1
        results.append(SiteResult(key, placement, label))
    return tuple(results)


def _analyse(config: PoPlacementConfig, reader: PoDirectionReader) -> dict[StationKey, Placement]:
    raw_channels = read_po_geometries(config.channels, (config.channel_id_field,), config.project_crs)
    channels = {key[0]: geometry for key, geometry in raw_channels.items()}
    valid = [(key, geom) for key, geom in channels.items() if geom is not None and geom.is_valid and not geom.is_empty]
    tree = STRtree([geom for _, geom in valid])
    if config.station_mode == "polygon":
        stations: dict[StationKey, BaseGeometry | None] = {(key, key): None for key in channels}
    else:
        if config.stations is None or not config.station_id_field or not config.station_channel_field:
            msg = "Points mode requires a station layer, station ID field and station channel ID field"
            raise ValueError(msg)
        source_stations = read_po_geometries(
            config.stations, (config.station_channel_field, config.station_id_field), config.project_crs
        )
        stations = {(key[0], key[1]): station for key, station in source_stations.items()}

    placements: dict[StationKey, Placement] = {}
    for station_key, station in stations.items():
        channel = station_key[0]
        extent = channels.get(channel)
        nearby: list[BaseGeometry] = []
        if extent is not None and extent.is_valid and not extent.is_empty:
            x0, y0, x1, y1 = extent.bounds
            margin = config.criteria.radius_m
            nearby = [
                valid[int(index)][1]
                for index in tree.query(box(x0 - margin, y0 - margin, x1 + margin, y1 + margin))
                if valid[int(index)][0] != channel
            ]
        result = place_section(
            extent,
            station,
            polygon_only=config.station_mode == "polygon",
            criteria=config.criteria,
            sample=reader.sample,
            support_id=reader.support_id,
            nearby_extents=nearby,
        )
        placements[station_key] = result if channel in channels else replace(result, reason="unknown_site_id")
    return placements


def _qa_properties(result: SiteResult, config: PoPlacementConfig, reader: PoDirectionReader) -> Properties:
    geometry = result.geometry
    support = geometry.support
    return {
        "channel_id": result.key[0],
        "station_id": result.key[1],
        "label": result.label,
        "run_id": config.run_id,
        "time_hours": reader.time,
        "vector_source": reader.vector_source,
        "vector_units": reader.vector_units,
        "east": support.east,
        "north": support.north,
        "mean_magnitude": support.mean_magnitude,
        "sample_positions": support.requested,
        "valid_positions": support.valid,
        "wet_positions": support.wet,
        "contributing_cells": support.contributing,
        "crossing_positions": geometry.crossing_positions,
        "crossing_valid": geometry.crossing_valid,
        "crossing_wet": geometry.crossing_wet,
        "crossing_cells": geometry.crossing_cells,
        "crossing_wet_cells": geometry.crossing_wet_cells,
        "crossing_directional": geometry.crossing_directional,
        "crossing_reverse": geometry.crossing_reverse,
        "crossing_oblique": geometry.crossing_oblique,
        "crossing_net_normal_fraction": geometry.crossing_net_normal_fraction,
        "coverage": support.coverage,
        "coherence": support.coherence,
        "min_depth_m": config.criteria.min_depth_m,
        "min_vector_magnitude": config.criteria.min_vector_magnitude,
        "bearing_deg": geometry.bearing_deg,
        "length_m": geometry.line.length if geometry.line is not None else None,
        "tangent_dot": geometry.perpendicular_dot,
        "left_normal_dot": geometry.orientation_dot,
        "outcome": geometry.outcome,
        "reason": geometry.reason,
        "warnings": ", ".join(geometry.warnings),
    }


def _write_candidate(path: Path, config: PoPlacementConfig, results: tuple[SiteResult, ...]) -> None:
    selected = {
        result.label: result for result in results if result.geometry.line is not None and result.label is not None
    }
    with fiona.open(
        path,
        mode="w",
        driver="GPKG",
        layer=config.output_layer,
        crs_wkt=config.project_crs.to_wkt(),
        schema={"geometry": "LineString", "properties": _NATIVE_FIELDS},
    ) as layer:
        for label, result in selected.items():
            line = result.geometry.line
            if line is None:
                msg = f"Missing candidate line for {label}"
                raise ValueError(msg)
            comment = _COMMENT_SEPARATOR.join(result.key)
            if result.geometry.outcome == "review_required":
                comment = f"{_REVIEW_COMMENT_PREFIX}{comment}"
            layer.write(
                {
                    "geometry": mapping(line),
                    "properties": {"Type": "Q_", "Label": label, "Comment": comment[:_COMMENT_WIDTH]},
                }
            )
    with fiona.open(path, mode="r", layer=config.output_layer) as layer:
        if (
            layer.schema["geometry"] != "LineString"
            or tuple(layer.schema["properties"].items()) != tuple(_NATIVE_FIELDS.items())
            or not _crs_matches(layer, config.project_crs)
            or len(layer) != len(selected)
        ):
            msg = f"TUFLOW PO schema or CRS did not round-trip: {path}"
            raise ValueError(msg)
        visited: set[str] = set()
        for feature in layer:
            label = _label(feature.properties["Label"], str(path))
            result = selected.get(label)
            if result is None or label.casefold() in visited or feature.properties["Type"] != "Q_":
                msg = f"TUFLOW PO labels or type did not round-trip: {path}"
                raise ValueError(msg)
            visited.add(label.casefold())
            written = shape(feature.geometry) if feature.geometry is not None else None
            original = result.geometry.line
            east, north = result.geometry.support.east, result.geometry.support.north
            if not isinstance(written, LineString) or original is None or not written.equals_exact(original, 0):
                msg = f"TUFLOW PO coordinates or vertex ordering did not round-trip: {label}"
                raise ValueError(msg)
            if east is None or north is None:
                msg = f"Missing candidate downstream direction for {label}"
                raise ValueError(msg)
            perpendicular, orientation = check_line_orientation(written, east, north)
            if orientation <= 0 or abs(perpendicular) * written.length > config.criteria.geometry_tolerance_m:
                msg = f"TUFLOW PO orientation or perpendicularity failed after reopen: {label}"
                raise ValueError(msg)


def _write_qa(
    path: Path, config: PoPlacementConfig, results: tuple[SiteResult, ...], reader: PoDirectionReader
) -> None:
    for name, geom_type in (("stations", "Point"), ("directions", "LineString")):
        expected_count = 0
        with fiona.open(
            path,
            mode="w",
            driver="GPKG",
            layer=name,
            crs_wkt=config.project_crs.to_wkt(),
            schema={"geometry": geom_type, "properties": _QA_FIELDS},
        ) as layer:
            for result in results:
                geom = result.geometry.anchor if name == "stations" else result.geometry.direction_arrow
                if name == "directions" and geom is None:
                    continue
                layer.write(
                    {
                        "geometry": mapping(geom) if geom is not None else None,
                        "properties": _qa_properties(result, config, reader),
                    }
                )
                expected_count += 1
        with fiona.open(path, mode="r", layer=name) as layer:
            if len(layer) != expected_count or not _crs_matches(layer, config.project_crs):
                msg = f"QA layer did not round-trip: {path} >> {name}"
                raise ValueError(msg)


def _crs_matches(layer: fiona.Collection, target: CRS) -> bool:
    crs = layer.crs_wkt
    return bool(crs and CRS.from_wkt(crs).equals(target, ignore_axis_order=True))


def _provenance(path: Path) -> dict[str, str | int]:
    stat = path.stat()
    return {"path": str(path), "size_bytes": stat.st_size, "modified_ns": stat.st_mtime_ns}


def _package_version(distribution: str) -> str:
    try:
        return version(distribution)
    except PackageNotFoundError:
        return "source checkout"


def _manifest(
    config: PoPlacementConfig,
    report: PoPlacementReport,
    reader: PoDirectionReader,
    wrapper_version: str | None,
    input_snapshot: list[dict[str, str | int]],
) -> dict[str, object]:
    return {
        "status": "engineering_trial",
        "scope": "2D flow across the supplied reporting extent",
        "software": {
            "ryan_tools": _package_version("ryan-tools"),
            "wrapper": wrapper_version,
            "pytuflow": reader.pytuflow_version,
            "fiona": _package_version("fiona"),
            "shapely": _package_version("shapely"),
            "pyproj": _package_version("pyproj"),
        },
        "project": {"path": str(config.project_root), "prefix": config.prefix, "crs_wkt": config.project_crs.to_wkt()},
        "source": {
            "run_id": config.run_id,
            "time": reader.time,
            "time_units": reader.time_units,
            "vector_source": reader.vector_source,
            "vector_units": reader.vector_units,
            "crs_wkt": reader.crs.to_wkt(),
            "bounds": reader.bounds,
            "cell_count": reader.cell_count,
            "confirmed_si": config.confirm_result_si,
            "files": input_snapshot,
        },
        "selections": {
            "channel_layer": config.channels.layer,
            "channel_id_field": config.channel_id_field,
            "station_mode": config.station_mode,
            "station_layer": config.stations.layer if config.stations else None,
            "station_id_field": config.station_id_field,
            "station_channel_field": config.station_channel_field,
            "existing_po": [{"path": str(source.path), "layer": source.layer} for source in config.existing_po],
            "prior_register": str(config.prior_register) if config.prior_register else None,
        },
        "criteria": asdict(config.criteria),
        "vector_threshold_evidence": {
            "declared_quantity": config.criteria.min_vector_quantity,
            "effective_quantity": validate_vector_threshold(
                config.criteria.min_vector_quantity,
                vector_source=reader.vector_source,
                vector_units=reader.vector_units,
            ),
            "effective_unit": reader.vector_units,
            "basis": "reader_dataset_convention_and_operator_confirmation",
        },
        "criteria_rationale": config.criteria_rationale,
        "outcome_counts": {key: report.counts[key] for key in ("accepted", "review_required", "rejected")},
        "output_layer": config.output_layer,
        "files": [str(path) for path in (report.candidate, report.qa, report.register, report.manifest)],
        "read_gis_po": report.read_gis_po,
    }


def _publish(
    config: PoPlacementConfig,
    report: PoPlacementReport,
    register: dict[StationKey, str],
    reader: PoDirectionReader,
    wrapper_version: str | None,
    input_snapshot: list[dict[str, str | int]],
) -> None:
    candidate, qa, register_path, manifest = report.candidate, report.qa, report.register, report.manifest
    if candidate is None or qa is None or register_path is None or manifest is None:
        msg = "Publishing requires all PO, QA, register and manifest paths"
        raise ValueError(msg)
    with staged_new_output(config.output_directory) as stage:
        stage.mkdir()
        _write_candidate(stage / candidate.name, config, report.results)
        _write_qa(stage / qa.name, config, report.results, reader)
        with (stage / register_path.name).open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(_REGISTER_FIELDS)
            writer.writerows((*key, label) for key, label in sorted(register.items()))
        with (stage / manifest.name).open("w", encoding="utf-8") as stream:
            json.dump(_manifest(config, report, reader, wrapper_version, input_snapshot), stream, indent=2)
            stream.write("\n")


def run_po_placement(
    config: PoPlacementConfig, *, write: bool = False, wrapper_version: str | None = None
) -> PoPlacementReport:
    """Evaluate every station and optionally publish a new, verified output bundle."""
    output = config.output_directory
    if not output.parent.is_dir():
        msg = f"Output parent directory does not exist: {output.parent}"
        raise NotADirectoryError(msg)
    if output.exists() or output.is_symlink():
        msg = f"Use a new output directory: {output}"
        raise FileExistsError(msg)
    input_paths = [config.configuration, config.xmdf, config.mesh, config.channels.path]
    input_paths.extend(source.path for source in config.existing_po)
    if config.stations is not None:
        input_paths.append(config.stations.path)
    if config.prior_register is not None:
        input_paths.append(config.prior_register)
    input_paths = list(dict.fromkeys(input_paths))
    snapshot = [_provenance(path) for path in input_paths]
    register, reserved_ids = _label_inputs(config)
    with _open_reader(config) as reader:
        if (
            not config.confirm_result_si
            or reader.time != config.time_hours
            or not reader.crs.equals(config.project_crs, ignore_axis_order=True)
        ):
            msg = "The selected snapshot must match the confirmed project CRS, SI units and exact timestamp"
            raise ValueError(msg)
        validate_vector_threshold(
            config.criteria.min_vector_quantity, vector_source=reader.vector_source, vector_units=reader.vector_units
        )
        placements = _analyse(config, reader)
        results = _allocate_labels(placements, config.prefix, register, reserved_ids)
        if [_provenance(path) for path in input_paths] != snapshot:
            msg = "An input changed during analysis. Retry with stable copies of the completed run and GIS."
            raise ValueError(msg)
        if not write:
            return PoPlacementReport(results, None, None, None, None, None)
        candidate = output / f"{config.output_layer}.gpkg"
        report = PoPlacementReport(
            results,
            candidate,
            output / "po_placement_qa.gpkg",
            output / "po_labels.csv",
            output / "manifest.json",
            f"Read GIS PO == {candidate} >> {config.output_layer}",
        )
        _publish(config, report, register, reader, wrapper_version, snapshot)
        return report
