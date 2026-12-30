"""Bind reviewed geographic and physical evidence to the existing comparison engine."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date
from math import isfinite
from pathlib import Path
from typing import Literal, TypedDict, cast

from ...functions.hydrology import kimberley_screening as k
from ...functions.hydrology import leinster_screening as g
from ...functions.hydrology import wheatbelt_screening as w
from ...functions.hydrology.arr1987.catalogue import METHODS, REGIONS
from ...functions.hydrology.arr1987.rainfall import rainfall_requests
from ...functions.hydrology.arr1987.screening import UNITS, Quantity, Review
from ...functions.hydrology.rainfall_inputs.legacy_arr87 import (
    ARR87ContinuousEvent,
    ARR87ContinuousResult,
    ARR87Curve,
    qualify_arr87_continuous_curves,
)
from ...functions.hydrology.rainfall_inputs.qualification import Location, Receipt
from ...functions.hydrology.regional_flow.methods import ARIS
from ...functions.hydrology.regional_integration.evidence import number
from ...functions.hydrology.regional_methods import Inputs, Rain, Region, suggest_methods
from .regional_batch import BatchSite
from .regional_flow_workflow import read_catchments
from .regional_hydrology_workflow import (
    Config,
    HistoricalIFD,
    exact_keys,
    geometry_holds,
    object_value,
    read_json,
    required_text,
)

SCHEMA = "regional-selection-v1"
GEO = {
    "area_km2": "area_km2",
    "mainstream_length_km": "mainstream_length_km",
    "eas_m_per_km": "eas_m_per_km",
    "latitude_deg": "centroid_lat_deg",
    "longitude_deg": "centroid_lon_deg",
}


def _array(value: object) -> list[object]:
    if not isinstance(value, list):
        msg = "Expected selection array"
        raise ValueError(msg)
    return cast(list[object], value)


def _text(row: Mapping[str, object], key: str) -> str:
    return required_text(row.get(key), key)


def _optional(row: Mapping[str, str], name: str) -> float | None:
    return float(row[name]) if row.get(name) else None


def _location(value: object) -> Location:
    row = object_value(value)
    return Location(
        number(row["latitude"]),
        number(row["longitude"]),
        cast(Literal["EPSG:4283", "EPSG:4326", "EPSG:7844"], row["crs"]),
        cast(Literal["point", "centroid", "outlet", "representative", "catchment"], row["role"]),
        cast(str | None, row.get("geometry_sha256")),
    )


@dataclass(frozen=True)
class Archive:
    """Previously checked historical manifest and original pinned raw bytes."""

    source: HistoricalIFD
    centroid: Location
    receipt: Receipt
    curves: tuple[ARR87Curve, ...]
    as_of: date
    max_age_days: int

    def qualify(self, events: Sequence[ARR87ContinuousEvent]) -> ARR87ContinuousResult | None:
        available = {curve.ari_year for curve in self.curves}
        selected = [e for e in events if e.ari_year in available]
        if not selected:
            return None
        return qualify_arr87_continuous_curves(
            self.curves,
            self.receipt,
            self.source.raw_source.path,
            requested=self.centroid,
            events=selected,
            required_provider_version=self.receipt.provider_version,
            as_of=self.as_of,
            max_age_days=self.max_age_days,
        )


def _archive(source: HistoricalIFD) -> Archive:
    source.manifest.verify()
    source.raw_source.verify()
    data = read_json(source.manifest.path)
    r = object_value(data["receipt"])
    received = date.fromisoformat(_text(r, "received_on"))
    retrieved = date.fromisoformat(_text(r, "retrieved_on")) if r.get("retrieved_on") is not None else None
    assumptions = tuple(required_text(a, "assumption") for a in _array(r["assumptions"]))
    receipt = Receipt(
        _text(r, "dataset"),
        _text(r, "source_key"),
        _text(r, "data_version"),
        _text(r, "provider_version"),
        _text(r, "source_url"),
        _text(r, "licence"),
        _location(r["location"]),
        retrieved,
        received,
        _text(r, "raw_sha256"),
        _text(r, "adapter"),
        assumptions,
        _text(r, "units"),
        r["location_verified"] is True,
    )
    curves = tuple(
        ARR87Curve(cast(int, row["ari_year"]), tuple(number(v) for v in _array(row["coefficients"])))
        for row in map(object_value, _array(data["curves"]))
    )
    age = data["max_age_days"]
    if type(age) is not int:
        msg = "Invalid historical freshness policy"
        raise ValueError(msg)
    return Archive(source, _location(data["requested"]), receipt, curves, date.fromisoformat(_text(data, "as_of")), age)


def _regions(value: object) -> tuple[Region, ...]:
    result: list[Region] = []
    for entry in _array(value):
        row = object_value(entry)
        exact_keys(row, {"name", "source", "covers_catchment", "distance_km"})
        result.append(
            Region(
                _text(row, "name"),
                _text(row, "source"),
                cast(bool, row["covers_catchment"]),
                number(row["distance_km"]),
            )
        )
    if result:
        suggest_methods(result, nearby_km=0)  # validate duplicate IDs
    return tuple(result)


def _arr_review(row: Mapping[str, str], regions: Sequence[Region], physical: object, archive: Archive | None) -> Review:
    item = object_value(physical)
    allowed = {"physical_class", "physical_evidence", "mar_basis", "mar_source", "clearing_percent"}
    if set(item) - allowed or not {"physical_class", "physical_evidence"} <= set(item):
        msg = "Invalid ARR1987 physical review"
        raise ValueError(msg)
    covered = tuple(r.name for r in regions if r.name in REGIONS and r.covers_catchment)
    overlap = tuple(r.name for r in regions if r.name in REGIONS and r.distance_km == 0)
    arr_regions = covered if len(covered) == 1 and len(overlap) == 1 else overlap
    state = "confirmed" if len(covered) == len(overlap) == 1 else "crossing" if len(overlap) > 1 else ""
    quantities = {
        name: Quantity(float(row[name]), UNITS[name])
        for name in ("area_km2", "mainstream_length_km", "eas_m_per_km", "mar_mm")
        if row.get(name)
    }
    if "clearing_percent" in item:
        quantities["clearing_percent"] = Quantity(number(item["clearing_percent"]), "%")
    return Review(
        row["catchment_id"],
        arr_regions,
        state,
        "; ".join(r.source for r in regions if r.name in arr_regions),
        _text(item, "physical_class"),
        "confirmed",
        _text(item, "physical_evidence"),
        row["geometry_source"],
        row["slope_method"],
        row["slope_source"],
        quantities,
        _text(item, "mar_basis") if "mar_basis" in item else "",
        _text(item, "mar_source") if "mar_source" in item else "",
        "ARR1987" if archive else "",
        archive.source.manifest.review_evidence if archive else "",
        "input_checks_passed_not_engineering_approved" if archive else "",
    )


def _arr_rain(review: Review, archive: Archive, regions: Sequence[Region], radius: float) -> dict[str, Rain]:
    rain: dict[str, Rain] = {}
    for candidate in suggest_methods(regions, nearby_km=radius):
        method = METHODS.get(candidate.method)
        if method is None or method.family != "PRM":
            continue
        try:
            events = rainfall_requests(
                review,
                candidate.method,
                fringe_reference="" if candidate.region.covers_catchment else candidate.region.source,
            )
        except ValueError:
            continue  # existing method screen reports the physical/region failure
        result = archive.qualify(events)
        if result is not None:
            rain[candidate.method] = Rain(result, archive.centroid, archive.source.raw_source.path)
    return rain


class RainFields(TypedDict):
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
    manifest_sha256: str
    qualification_status: str
    sampled_latitude_deg: float
    sampled_longitude_deg: float
    provider_version: str


def _rain_fields(archive: Archive, row: ARR87ContinuousResult, index: int) -> RainFields:
    # All values come from replay of pinned source curves, not manual depth declarations.
    event = row.rows[index]
    loc, node = row.requested, row.receipt.location
    return RainFields(
        edition="ARR1987",
        duration_min=int(event.event.duration_min),
        ari_years=event.event.ari_year,
        probability_kind="ARI_year",
        spatial_basis="centroid_point",
        adjustment="baseline",
        latitude_deg=loc.latitude,
        longitude_deg=loc.longitude,
        datum=loc.crs,
        receipt_sha256=row.receipt.raw_sha256,
        review_reference=archive.source.manifest.review_evidence,
        manifest_sha256=archive.source.manifest.sha256,
        qualification_status=row.status,
        sampled_latitude_deg=node.latitude,
        sampled_longitude_deg=node.longitude,
        provider_version=row.receipt.provider_version,
    )


def _kim_rain(archive: Archive) -> tuple[k.Rainfall, ...]:
    result = archive.qualify([ARR87ContinuousEvent(24, ari, "Flavell Kimberley 24 h") for ari in ARIS])
    if result is None:
        return ()
    return tuple(
        k.Rainfall(depth=k.Quantity(r.depth_mm, "mm"), **_rain_fields(archive, result, i))
        for i, r in enumerate(result.rows)
    )


def _wheat_rain(archive: Archive) -> tuple[w.Rainfall, ...]:
    events = [ARR87ContinuousEvent(12, ari, "Flavell Wheatbelt 12 h") for ari in ARIS if ari <= 50]
    events.append(ARR87ContinuousEvent(24, 50, "Flavell Wheatbelt screening 24 h"))
    result = archive.qualify(events)
    if result is None:
        return ()
    return tuple(
        w.Rainfall(
            depth=w.Quantity(r.depth_mm, "mm"),
            grid_reference=archive.receipt.source_url,
            sampled_datum=result.receipt.location.crs,
            **_rain_fields(archive, result, i),
        )
        for i, r in enumerate(result.rows)
    )


def _physical(  # noqa: C901 - retain family-specific evidence binding
    row: Mapping[str, str], site: dict[str, object], regions: Sequence[Region], radius: float, archive: Archive | None
) -> BatchSite:
    cid = row["catchment_id"]
    inputs = Inputs(cid)
    by_region = {r.name: r for r in regions}
    leinster = site.get("leinster")
    if leinster is not None:
        p = object_value(leinster)
        if set(p) - {"physical_class", "physical_reference", "missing_slope_reason"}:
            msg = "Unknown Leinster physical field"
            raise ValueError(msg)
        area, length = _optional(row, "area_km2"), _optional(row, "mainstream_length_km")
        if area is not None and length is not None:
            slope = _optional(row, "eas_m_per_km")
            inputs = replace(
                inputs,
                leinster=g.Review(
                    cid,
                    area,
                    length,
                    row["geometry_source"],
                    "leinster" if by_region.get("leinster") and by_region["leinster"].covers_catchment else "outside",
                    _text(p, "physical_class"),
                    _text(p, "physical_reference"),
                    slope,
                    row["slope_method"] if slope is not None else "",
                    row["slope_source"] if slope is not None else "",
                    _text(p, "missing_slope_reason") if "missing_slope_reason" in p else "",
                ),
            )
    if site.get("arr1987") is not None:
        review = _arr_review(row, regions, site["arr1987"], archive)
        inputs = replace(
            inputs, arr1987=review, rainfall=_arr_rain(review, archive, regions, radius) if archive and regions else {}
        )
    kim_rain: tuple[k.Rainfall, ...] = ()
    if site.get("kimberley") is not None:
        p = object_value(site["kimberley"])
        exact_keys(p, {"physical_class", "physical_reference", "study_region"})
        region = by_region.get("flavell_kimberley")
        review_k = k.review_from_geometry_row(
            row,
            region=_text(p, "study_region") if region and region.covers_catchment else "outside",
            region_reference=region.source if region else "",
            physical_class=_text(p, "physical_class"),
            physical_reference=_text(p, "physical_reference"),
        )
        inputs = replace(inputs, kimberley=review_k)
        if archive:
            kim_rain = _kim_rain(archive)
    if site.get("wheatbelt") is not None:
        p = object_value(site["wheatbelt"])
        required = {"soil", "clearing", "history", "storage", "physical_reference"}
        if not required <= set(p) <= required | {"growth"}:
            msg = "Invalid Wheatbelt physical review"
            raise ValueError(msg)
        region = by_region.get("flavell_wheatbelt")
        geometry = {
            name: w.Quantity(float(row[GEO[name]]), unit) for name, unit, *_ in w.GEOMETRY if row.get(GEO[name])
        }
        clearing = tuple(w.Quantity(number(v), "%") for v in _array(p["clearing"]))
        if len(clearing) != 3:
            msg = "Wheatbelt clearing requires agricultural, other, unknown percentages"
            raise ValueError(msg)
        growth = p.get("growth")
        if growth not in (None, "semi-log", "log-log"):
            msg = "Unknown Wheatbelt growth convention"
            raise ValueError(msg)
        inputs = replace(
            inputs,
            wheatbelt=w.Review(
                cid,
                geometry,
                row["geometry_source"],
                row["slope_method"],
                row["coordinate_crs"],
                "reviewed_wheatbelt" if region and region.covers_catchment else "outside",
                _text(p, "soil"),
                clearing,
                _text(p, "history"),
                _text(p, "storage"),
                _text(p, "physical_reference"),
                _wheat_rain(archive) if archive else (),
                slope_reference=row["slope_source"],
            ),
            growth=growth,
        )
    return BatchSite(inputs, regions, kim_rain)


@dataclass(frozen=True)
class Selection:
    sites: tuple[BatchSite, ...]
    nearby_km: float


def load_selection(config: Config, catchments: Path) -> Selection:
    """Require reviewed records for every catchment; omit unknown region or physical evidence."""
    if config.regional_selection is None:
        msg = "No regional selection evidence"
        raise ValueError(msg)
    evidence = config.regional_selection
    evidence.verify()
    payload = read_json(evidence.path)
    exact_keys(payload, {"schema", "nearby_km", "sites"})
    radius = number(payload["nearby_km"])
    if payload["schema"] != SCHEMA or radius < 0 or not isfinite(radius):
        msg = "Invalid selection schema or nearby radius"
        raise ValueError(msg)
    known = {c.identifier: c.values for c in read_catchments(catchments)}
    holds = geometry_holds(catchments)
    histories = {item.catchment_id: item for item in config.historical_ifd}
    sites: dict[str, BatchSite] = {}
    for entry in _array(payload["sites"]):
        site = object_value(entry)
        if (
            not {"catchment_id", "regions"}
            <= set(site)
            <= {"catchment_id", "regions", "arr1987", "leinster", "kimberley", "wheatbelt"}
        ):
            msg = "Unknown or missing regional selection fields"
            raise ValueError(msg)
        cid = _text(site, "catchment_id")
        if cid not in known or cid in sites:
            msg = "Unknown or duplicate regional selection catchment"
            raise ValueError(msg)
        regions = _regions(site["regions"])
        if cid in holds:
            if regions or set(site) != {"catchment_id", "regions"}:
                msg = "Held geometry cannot acquire selection evidence"
                raise ValueError(msg)
            sites[cid] = BatchSite(Inputs(cid), ())
            continue
        row = known[cid]
        native = row.get("region") == "pilbara_typical"
        pilbara = next((r for r in regions if r.name == "flavell_pilbara"), None)
        if native != bool(pilbara and pilbara.covers_catchment):
            msg = "Regional assessment disagrees with sealed Pilbara classification"
            raise ValueError(msg)
        archive = _archive(histories[cid]) if cid in histories else None
        sites[cid] = _physical(row, site, regions, radius, archive)
    if sites.keys() != known.keys():
        msg = "Selection must account for every catchment"
        raise ValueError(msg)
    evidence.verify()
    return Selection(tuple(sites.values()), radius)
