"""Read-only, version-pinned candidate geographic screening for regional reports.

Candidate geometry is evidence to review, never an automatic Region assertion.
Approved method selection continues through the existing reviewed selection contract.
"""

from collections.abc import Iterator, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from typing import Any, Protocol, cast

import fiona  # pyright: ignore[reportMissingTypeStubs]
from pyproj import CRS, Transformer
from shapely.geometry import MultiPolygon, Polygon, shape
from shapely.ops import transform

from ...functions.hydrology.arr1987.catalogue import REGIONS
from .regional_hydrology_workflow import (
    ReviewedInput,
    exact_keys,
    object_value,
    read_json,
    required_text,
    reviewed_input,
)

SCHEMA = "regional-boundary-candidates-v1"
AUDIT_SCHEMA = "regional-boundary-audit-v1"
ALBERS = "EPSG:9473"
LOCAL_FLAVELL = frozenset({"flavell_pilbara", "flavell_kimberley", "flavell_wheatbelt", "leinster"})
FAMILIES = {"ARR1987", "RFFE", "RFFE fringe", "Flavell"}


class _VectorFeature(Protocol):
    @property
    def id(self) -> str: ...
    @property
    def properties(self) -> Mapping[str, object]: ...
    @property
    def geometry(self) -> Any: ...


class _VectorSource(Protocol):
    @property
    def crs_wkt(self) -> str | None: ...
    def __iter__(self) -> Iterator[_VectorFeature]: ...


def _open_vector(path: Path, layer: str) -> AbstractContextManager[_VectorSource]:
    # Fiona provides the supported driver and model; its Python API lacks type stubs.
    return cast(AbstractContextManager[_VectorSource], fiona.open(path, layer=layer, mode="r"))  # pyright: ignore[reportUnknownMemberType]


@dataclass(frozen=True)
class Feature:
    key: str
    family: str
    method_region: str | None
    source: str
    file_sha256: str
    layer: str
    fid: str
    attributes: Mapping[str, object]
    note: str
    geometry: Polygon | MultiPolygon


def _polygon(geometry: object) -> Polygon | MultiPolygon:
    if not isinstance(geometry, (Polygon, MultiPolygon)) or geometry.is_empty or not geometry.is_valid:
        msg = "Expected valid nonempty polygon or multipolygon"
        raise ValueError(msg)
    if not isfinite(geometry.area) or geometry.area <= 0:
        msg = "Invalid polygon area"
        raise ValueError(msg)
    return geometry


def _albers(geometry: Polygon | MultiPolygon, source: CRS) -> Polygon | MultiPolygon:
    geographic = CRS("EPSG:7844")
    to_geo = Transformer.from_crs(source, geographic, always_xy=True, allow_ballpark=False, only_best=True)
    bounds = transform(to_geo.transform, geometry).bounds
    if not all(isfinite(v) for v in bounds) or not (
        110 <= bounds[0] < bounds[2] <= 155 and -45 <= bounds[1] < bounds[3] <= -9
    ):
        msg = "Catchment is outside validated Australian geographic extent or CRS is incorrect"
        raise ValueError(msg)
    if source == CRS(ALBERS):
        return _polygon(geometry)
    transformer = Transformer.from_crs(source, ALBERS, always_xy=True, allow_ballpark=False, only_best=True)
    return _polygon(transform(transformer.transform, geometry))


def _records(value: object) -> list[dict[str, object]]:
    if not isinstance(value, list) or not value:
        msg = "Expected nonempty catalogue records"
        raise ValueError(msg)
    return [object_value(row) for row in cast(list[object], value)]


def _feature(
    dataset: dict[str, object],
    record: dict[str, object],
    fid: str,
    attributes: dict[str, object],
    geometry: Polygon | MultiPolygon,
    evidence: ReviewedInput,
) -> Feature:
    exact_keys(record, {"key", "method_region", "note"})
    family = required_text(dataset["family"], "family")
    region = record["method_region"]
    if region is not None and (
        not isinstance(region, str)
        or family not in {"ARR1987", "Flavell"}
        or region not in (REGIONS if family == "ARR1987" else LOCAL_FLAVELL)
    ):
        msg = "Invalid mapped method region or RFFE used as a local method"
        raise ValueError(msg)
    return Feature(
        required_text(record["key"], "key"),
        family,
        region,
        evidence.review_evidence,
        evidence.sha256,
        required_text(dataset["layer"], "layer"),
        fid,
        attributes,
        required_text(record["note"], "note"),
        geometry,
    )


def load_features(catalogue: ReviewedInput) -> tuple[dict[str, object], tuple[Feature, ...]]:
    """Require a complete, byte-pinned inventory; leave original attributes untouched."""
    catalogue.verify()
    raw = read_json(catalogue.path)
    exact_keys(raw, {"schema", "catchment_layer", "catchment_id_field", "nearby_km", "datasets"})
    _radius(raw["nearby_km"])
    if raw["schema"] != SCHEMA:
        msg = "Unsupported candidate boundary catalogue; approval is not supported by this schema"
        raise ValueError(msg)
    required_text(raw["catchment_layer"], "catchment_layer")
    required_text(raw["catchment_id_field"], "catchment_id_field")
    result: list[Feature] = []
    for row in _records(raw["datasets"]):
        exact_keys(row, {"family", "input", "layer", "features"})
        if row["family"] not in FAMILIES:
            msg = "Unknown candidate boundary family"
            raise ValueError(msg)
        evidence = reviewed_input(row["input"], catalogue.path.absolute().parent)
        mapping = object_value(row["features"])
        layer = required_text(row["layer"], "layer")
        seen: set[str] = set()
        with _open_vector(evidence.path, layer) as source:
            if not source.crs_wkt or CRS.from_wkt(source.crs_wkt) != CRS(ALBERS):
                msg = "Master boundary layer must be GDA2020 / Australian Albers (EPSG:9473)"
                raise ValueError(msg)
            for item in source:
                fid = str(item.id)
                if fid not in mapping or fid in seen or item.geometry is None:
                    msg = "Unexpected, duplicate or missing boundary feature"
                    raise ValueError(msg)
                seen.add(fid)
                result.append(
                    _feature(
                        row,
                        object_value(mapping[fid]),
                        fid,
                        dict(item.properties),
                        _polygon(shape(item.geometry)),
                        evidence,
                    )
                )
        if seen != mapping.keys() or not seen:
            msg = "Boundary feature inventory does not match pinned catalogue"
            raise ValueError(msg)
        evidence.verify()
    if len({f.key for f in result}) != len(result):
        msg = "Duplicate boundary catalogue keys"
        raise ValueError(msg)
    catalogue.verify()
    return raw, tuple(result)


def _radius(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not isfinite(value) or value < 0:
        msg = "Expected finite nonnegative boundary search radius in km"
        raise ValueError(msg)
    return float(value)


def _observations(
    basin: Polygon | MultiPolygon, features: tuple[Feature, ...], nearby_km: float
) -> list[dict[str, object]]:
    records: list[dict[str, object]] = []
    for f in features:
        overlap = basin.intersection(f.geometry).area
        relation = (
            "covers"
            if f.geometry.covers(basin)
            else "crosses"
            if overlap > 0
            else "touches"
            if f.geometry.intersects(basin)
            else "disjoint"
        )
        distance = basin.distance(f.geometry) / 1000
        boundary_distance = basin.distance(f.geometry.boundary) / 1000
        comparison_role = (
            "covered_near_edge"
            if relation == "covers" and boundary_distance <= nearby_km
            else "covered"
            if relation == "covers"
            else "boundary_crossing"
            if relation == "crosses"
            else "boundary_touch"
            if relation == "touches"
            else "nearby_comparison"
            if distance <= nearby_km
            else "outside_search_radius"
        )
        records.append(
            {
                "key": f.key,
                "family": f.family,
                "method_region": f.method_region,
                "source": f.source,
                "file_sha256": f.file_sha256,
                "layer": f.layer,
                "fid": f.fid,
                "attributes": dict(f.attributes),
                "note": f.note,
                "relation": relation,
                "overlap_area_km2": overlap / 1e6,
                "overlap_percent": 100 * overlap / basin.area,
                "distance_to_region_km": distance,
                "distance_to_boundary_km": boundary_distance,
                "comparison_role": comparison_role,
                "nearby_km": nearby_km,
                "status": "reviewed_candidate_not_approved",
            }
        )
    return records


def review_boundaries(
    catalogue: ReviewedInput,
    polygons: ReviewedInput,
    catchment_ids: set[str],
    held: set[str],
) -> dict[str, object]:
    """Compare polygon overlap and approximate projected proximity without activating methods.

    Both inputs are verified before and after reading; held catchments acquire no
    geometric measurements. A disjoint candidate is not evidence of exclusion.
    """
    raw, features = load_features(catalogue)
    nearby_km = _radius(raw["nearby_km"])
    polygons.verify()
    if not held <= catchment_ids or len({v.casefold() for v in catchment_ids}) != len(catchment_ids):
        msg = "Invalid or ambiguous project catchment IDs"
        raise ValueError(msg)
    sites: dict[str, object] = {cid: [] for cid in sorted(held)}
    seen: set[str] = set()
    with _open_vector(polygons.path, required_text(raw["catchment_layer"], "layer")) as source:
        if not source.crs_wkt:
            msg = "Missing catchment polygon CRS"
            raise ValueError(msg)
        crs = CRS.from_wkt(source.crs_wkt)
        field = required_text(raw["catchment_id_field"], "catchment_id_field")
        for row in source:
            cid = required_text(row.properties.get(field), field)
            if cid not in catchment_ids or cid in seen:
                msg = "Unknown or duplicate catchment polygon ID"
                raise ValueError(msg)
            seen.add(cid)
            if cid in held:
                continue
            if row.geometry is None:
                msg = "Missing non-held catchment polygon"
                raise ValueError(msg)
            sites[cid] = _observations(_albers(_polygon(shape(row.geometry)), crs), features, nearby_km)
    if sites.keys() != catchment_ids:
        msg = "Candidate review must account for every catchment"
        raise ValueError(msg)
    polygons.verify()
    load_features(catalogue)  # verify the full pinned feature inventory again
    return {
        "schema": AUDIT_SCHEMA,
        "catalogue_sha256": catalogue.sha256,
        "catchment_polygons_sha256": polygons.sha256,
        "catchment_crs": crs.to_string(),
        "area_crs": ALBERS,
        "nearby_km": nearby_km,
        "distance_basis": "Approximate planar distance in EPSG:9473; screening only, not geodesic",
        "status": "CANDIDATE_ONLY_NO_GEOGRAPHIC_ACTIVATION",
        "sites": sites,
    }
