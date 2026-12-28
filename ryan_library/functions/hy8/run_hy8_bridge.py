# ryan_library/functions/hy8/run_hy8_bridge.py
"""Convert TUFLOW culvert maximum exports into run_hy8 models."""

from __future__ import annotations

__lazy_modules__ = ["pandas"]

import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, cast

from loguru import logger
from pandas import DataFrame, isna
from run_hy8 import (
    CulvertBarrel,
    CulvertCrossing,
    CulvertMaterial,
    CulvertShape,
    FlowDefinition,
    FlowMethod,
    Hy8Project,
    ImprovedInletEdgeType,
    InletType,
    RoadwaySurface,
    TailwaterDefinition,
    UnitSystem,
)
from run_hy8.inlet_configurations import parse_inlet_configuration, resolve_v8_inlet_configuration
from run_hy8.units import cms_to_cfs

_SLUG_PATTERN: re.Pattern[str] = re.compile(pattern=r"[^A-Za-z0-9]+")


def _empty_raw_mapping() -> dict[str, Any]:
    return {}


def _default_shape_map() -> dict[str, CulvertShape]:
    return {"C": CulvertShape.CIRCLE, "R": CulvertShape.BOX}


def _default_material_map() -> dict[str, CulvertMaterial]:
    return {
        "R": CulvertMaterial.CONCRETE,
        "C": CulvertMaterial.CORRUGATED_STEEL,
    }


def _coerce_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number) or number == -99999.0:
        return None
    return number


def _coerce_string(value: Any) -> str:
    if value is None or isna(value):
        return ""
    text: str = str(value).strip()
    return text


def _optional_number(row: Mapping[str, Any], *keys: str) -> float | None:
    """Reject damaged data or conflicting aliases before selecting a default."""
    selected = None
    for key in keys:
        raw = row.get(key)
        if not _coerce_string(raw):
            continue
        value = _coerce_float(raw)
        if value is None or (selected is not None and selected != value):
            msg = f"Invalid or conflicting {key} value {raw!r}"
            raise ValueError(msg)
        selected = value
    return selected


def _slugify(value: str, *, fallback: str = "Crossing") -> str:
    candidate: str = _SLUG_PATTERN.sub("_", value).strip("_")
    return candidate or fallback


def _compose_label(internal_name: str, chan_id: str, row_index: int | str | None) -> str:
    parts: list[str] = []
    if internal_name:
        parts.append(internal_name)
    if chan_id:
        parts.append(chan_id)
    if row_index is not None:
        parts.append(f"row={row_index}")
    if not parts:
        return "unknown culvert"
    return " / ".join(parts)


@dataclass(slots=True)
class Hy8CulvertOptions:
    """Configuration controlling how TUFLOW rows are mapped to HY-8 objects."""

    units: UnitSystem = UnitSystem.SI
    default_material: CulvertMaterial = CulvertMaterial.CONCRETE
    material_by_flag: dict[str, CulvertMaterial] = field(default_factory=_default_material_map)
    shape_by_flag: dict[str, CulvertShape] = field(default_factory=_default_shape_map)
    default_number_of_barrels: int = 1
    roadway_width_multiplier: float = 6.0
    minimum_roadway_width: float = 5.0
    roadway_crest_offset: float = 0.5
    tailwater_minimum_gap: float = 0.05
    flow_minimum_factor: float = 0.9
    flow_maximum_factor: float = 1.1
    minimum_flow_cms: float = 0.005
    crossing_name_template: str = "{internal}_{chan}"
    flow_builder: Callable[[CulvertMaximumRecord, Hy8CulvertOptions], FlowDefinition] | None = None
    roadway_width_builder: Callable[[CulvertMaximumRecord, Hy8CulvertOptions], float] | None = None
    roadway_crest_builder: Callable[[CulvertMaximumRecord, Hy8CulvertOptions], float] | None = None
    barrel_count_builder: Callable[[CulvertMaximumRecord, Hy8CulvertOptions], int] | None = None
    default_inlet_type: int = 1
    default_inlet_edge_type: int = 0
    default_inlet_edge_type71: int = 0
    default_improved_inlet_edge_type: int = 0
    display_units: UnitSystem | None = field(default=None, kw_only=True)


@dataclass(slots=True)
class CulvertMaximumRecord:
    """Strongly-typed view over the culvert maximum export inputs."""

    row_index: int | str | None
    trim_runcode: str
    internal_name: str
    chan_id: str
    flow_q: float
    ds_headwater: float
    ds_invert: float
    us_invert: float
    height: float
    length: float
    flag: str
    velocity: float | None = None
    us_headwater: float | None = None
    us_obvert: float | None = None
    ds_obvert: float | None = None
    mannings_n: float | None = None
    slope_percent: float | None = None
    blockage_percent: float | None = None
    area_culv: float | None = None
    raw: Mapping[str, Any] = field(default_factory=_empty_raw_mapping)
    width: float | None = None
    number_of_barrels: float | None = None

    @classmethod
    def from_mapping(cls, row: Mapping[str, Any], *, row_index: int | str | None) -> CulvertMaximumRecord | None:
        trim_runcode: str = _coerce_string(row.get("trim_runcode"))
        internal_name: str = _coerce_string(row.get("internalName"))
        chan_id: str = _coerce_string(row.get("Chan ID"))
        q: float | None = _coerce_float(row.get("Q"))
        ds_headwater: float | None = _coerce_float(row.get("DS_h"))
        ds_invert: float | None = _coerce_float(row.get("DS Invert"))
        us_invert: float | None = _coerce_float(row.get("US Invert"))
        height: float | None = _coerce_float(row.get("Height"))
        length: float = _coerce_float(row.get("Length")) or 0.0
        flag = (_coerce_string(row.get("Type")) or _coerce_string(row.get("Flags"))).upper()
        label: str = _compose_label(internal_name, chan_id, row_index)

        missing: list[str] = []
        if q is None or q <= 0:
            missing.append("Q")
        if ds_headwater is None:
            missing.append("DS_h")
        if ds_invert is None:
            missing.append("DS Invert")
        if us_invert is None:
            missing.append("US Invert")
        if height is None or height <= 0:
            missing.append("Height")
        if length <= 0:
            missing.append("Length")
        if missing:
            logger.warning("Skipping {} because {} are missing or invalid.", label, ", ".join(missing))
            return None

        assert q is not None
        assert ds_headwater is not None
        assert ds_invert is not None
        assert us_invert is not None
        assert height is not None

        ds_obvert: float | None = _coerce_float(row.get("DS Obvert"))
        us_obvert: float | None = _coerce_float(row.get("US Obvert"))
        us_headwater: float | None = _coerce_float(row.get("US_h"))
        velocity: float | None = _coerce_float(row.get("V"))
        slope_percent: float | None = _coerce_float(row.get("pSlope"))
        blockage_percent = _optional_number(row, "pBlockage")
        mannings_n = _optional_number(row, "n or Cd", "Mannings_n")
        area_culv = _optional_number(row, "Area_Culv", "area_culv")
        raw_mapping: dict[str, Any] = {str(key): value for key, value in row.items()}

        return cls(
            row_index=row_index,
            trim_runcode=trim_runcode,
            internal_name=internal_name,
            chan_id=chan_id,
            flow_q=q,
            ds_headwater=ds_headwater,
            ds_invert=ds_invert,
            us_invert=us_invert,
            height=height,
            length=length,
            width=_optional_number(row, "Diam_Width", "Width"),
            number_of_barrels=_optional_number(row, "Num_barrels", "num_barrels", "Barrels"),
            flag=flag,
            velocity=velocity,
            us_headwater=us_headwater,
            us_obvert=us_obvert,
            ds_obvert=ds_obvert,
            mannings_n=mannings_n,
            slope_percent=slope_percent,
            blockage_percent=blockage_percent,
            area_culv=area_culv,
            raw=raw_mapping,
        )

    @property
    def identifier(self) -> str:
        label: str = _compose_label(self.internal_name, self.chan_id, self.row_index)
        if self.trim_runcode:
            return f"{label} ({self.trim_runcode})"
        return label


def maximums_dataframe_to_crossings(
    maximums: DataFrame,
    *,
    options: Hy8CulvertOptions | None = None,
) -> list[CulvertCrossing]:
    """Convert the Maximums sheet into HY-8 crossings."""
    cfg: Hy8CulvertOptions = options or Hy8CulvertOptions()
    if not maximums.columns.is_unique:
        msg = "Duplicate Maximums column names"
        raise ValueError(msg)
    if maximums.empty:
        return []

    raw_rows = cast(
        "list[dict[str, Any]]",
        maximums.to_dict(orient="records"),
    )
    indexes: Sequence[int | str] = list(maximums.index)
    crossings: list[CulvertCrossing] = []
    for idx, raw_row in zip(indexes, raw_rows, strict=True):
        record: CulvertMaximumRecord | None = CulvertMaximumRecord.from_mapping(raw_row, row_index=idx)
        if record is None:
            continue
        crossing: CulvertCrossing = build_crossing_from_record(record, options=cfg)
        crossings.append(crossing)
    logger.info("Built {} HY-8 crossings from {} rows.", len(crossings), len(raw_rows))
    return crossings


def maximums_dataframe_to_project(
    maximums: DataFrame,
    *,
    project_title: str,
    designer: str = "",
    project_notes: str | None = None,
    options: Hy8CulvertOptions | None = None,
) -> Hy8Project:
    """Build one complete SI screening project from independent TUFLOW maxima.

    Use Type C/R, Height, box Diam_Width, Length and inverts in metres, Q in
    m³/s, and DS_h as a constant level in metres. The project requires every
    source row and a unique crossing name per row. Inspect crossing notes for
    defaults before use. Custom builders are explicit user overrides.
    The optional display_units changes only HY-8 display, never SI source values.
    """
    cfg: Hy8CulvertOptions = options or Hy8CulvertOptions()
    project = Hy8Project(
        title=project_title,
        designer=designer,
        units=cfg.units,
        notes=project_notes or "",
        display_units=cfg.display_units,
    )
    project.crossings.extend(maximums_dataframe_to_crossings(maximums, options=cfg))
    if not project.crossings or len(project.crossings) != len(maximums):
        msg = "HY-8 export requires a valid crossing for every Maximums row. Check logged omissions."
        raise ValueError(msg)
    if len({c.name.casefold() for c in project.crossings}) != len(project.crossings):
        msg = "Duplicate HY-8 crossing name. Supply distinct run/channel identities or a unique crossing_name_template."
        raise ValueError(msg)
    project.assert_valid()
    return project


def build_crossing_from_record(
    record: CulvertMaximumRecord,
    *,
    options: Hy8CulvertOptions | None = None,
) -> CulvertCrossing:
    """Generate a single CulvertCrossing from one culvert maximum row."""
    cfg: Hy8CulvertOptions = options or Hy8CulvertOptions()
    name: str = _resolve_crossing_name(record, cfg)
    crossing = CulvertCrossing(name=name)
    _validate_source(record, cfg)
    crossing.flow = _build_flow(record, cfg)
    crossing.tailwater = _build_tailwater(record)
    _configure_roadway(crossing, record, cfg)
    barrel, count_source = _build_barrel(record, cfg)
    crossing.culverts = [barrel]
    crossing.notes = _build_notes(record, cfg, crossing, count_source)
    return crossing


def _validate_source(record: CulvertMaximumRecord, options: Hy8CulvertOptions) -> None:
    if options.units is not UnitSystem.SI:
        msg = "TUFLOW Maximums export requires SI units"
        raise ValueError(msg)
    if any(_coerce_float(v) is None or v <= 0 for v in (record.flow_q, record.height, record.length)):
        msg = f"{record.identifier} requires finite positive Q, Height and Length"
        raise ValueError(msg)
    if any(_coerce_float(v) is None for v in (record.us_invert, record.ds_invert, record.ds_headwater)):
        msg = f"{record.identifier} requires finite inverts and DS_h"
        raise ValueError(msg)
    if not record.chan_id.strip() or any(c in record.identifier for c in ('"', "\n", "\r")):
        msg = "HY-8 requires a Chan ID and single-line identifiers without double quotes"
        raise ValueError(msg)
    if record.ds_headwater < record.ds_invert:
        msg = f"{record.identifier} DS_h is below DS Invert"
        raise ValueError(msg)
    if record.blockage_percent not in (None, 0):
        msg = f"{record.identifier} has pBlockage={record.blockage_percent}. This bridge only models unblocked barrels."
        raise ValueError(msg)
    if record.mannings_n is not None and (not math.isfinite(record.mannings_n) or record.mannings_n <= 0):
        msg = f"{record.identifier} requires positive finite Manning roughness"
        raise ValueError(msg)


def _resolve_crossing_name(record: CulvertMaximumRecord, options: Hy8CulvertOptions) -> str:
    internal_slug: str = _slugify(record.internal_name or record.trim_runcode or "Scenario")
    chan_slug: str = _slugify(record.chan_id or "CHAN")
    template: str = options.crossing_name_template or "{internal}_{chan}"
    try:
        raw_name = template.format(internal=internal_slug, chan=chan_slug, record=record)
    except (KeyError, ValueError):
        raw_name = f"{internal_slug}_{chan_slug}"
    return _slugify(raw_name, fallback=internal_slug)


def _build_flow(record: CulvertMaximumRecord, options: Hy8CulvertOptions) -> FlowDefinition:
    if options.flow_builder is not None:
        return options.flow_builder(record, options)

    design = record.flow_q
    # Apply the legacy floor only when it leaves the source design flow intact.
    minimum = design * options.flow_minimum_factor
    if options.minimum_flow_cms < design:
        minimum = max(options.minimum_flow_cms, minimum)
    maximum = max(design + options.minimum_flow_cms, design * options.flow_maximum_factor)
    flow = FlowDefinition(method=FlowMethod.MIN_DESIGN_MAX, minimum=minimum, design=design, maximum=maximum)
    flow.assert_valid()
    # HY-8 v8 stores the three DISCHARGERANGE values in cfs at six decimals.
    if len({f"{cms_to_cfs(q):.6f}" for q in flow.sequence()}) != 3:
        msg = f"Q={design} cannot retain distinct flow values at HY-8 file precision"
        raise ValueError(msg)
    return flow


def _build_tailwater(record: CulvertMaximumRecord) -> TailwaterDefinition:
    # run-hy8 accepts equality. Retain the legacy gap option for API compatibility,
    # but never move the measured downstream invert to enforce a gap.
    return TailwaterDefinition(constant_elevation=record.ds_headwater, invert_elevation=record.ds_invert)


def _configure_roadway(crossing: CulvertCrossing, record: CulvertMaximumRecord, options: Hy8CulvertOptions) -> None:
    width: float = (
        options.roadway_width_builder(record, options)
        if options.roadway_width_builder
        else _default_roadway_width(record, options)
    )
    crest: float = (
        options.roadway_crest_builder(record, options)
        if options.roadway_crest_builder
        else _default_roadway_crest(record, options)
    )
    width = max(options.minimum_roadway_width, width)
    crossing.roadway.width = width
    crossing.roadway.surface = RoadwaySurface.PAVED
    half_width: float = width / 2.0
    # HY-8 constant roadways require exactly two equal-height endpoints.
    crossing.roadway.stations = [-half_width, half_width]
    crossing.roadway.elevations = [crest, crest]


def _default_roadway_width(record: CulvertMaximumRecord, options: Hy8CulvertOptions) -> float:
    return max(options.minimum_roadway_width, record.height * options.roadway_width_multiplier)


def _default_roadway_crest(record: CulvertMaximumRecord, options: Hy8CulvertOptions) -> float:
    candidates: list[float] = []
    for candidate in (
        record.us_headwater,
        record.ds_headwater,
        record.us_obvert if record.us_obvert is not None else record.us_invert + record.height,
        record.ds_obvert if record.ds_obvert is not None else record.ds_invert + record.height,
    ):
        if candidate is not None:
            candidates.append(candidate)
    base: float = max(candidates) if candidates else record.ds_headwater
    return base + max(0.0, options.roadway_crest_offset)


def _build_barrel(record: CulvertMaximumRecord, options: Hy8CulvertOptions) -> tuple[CulvertBarrel, str]:
    barrel = CulvertBarrel(name=record.chan_id or "Barrel")
    barrel.material = _resolve_material(record, options)
    barrel.shape = _infer_shape(record, options)
    span, rise = _resolve_span_rise(record, barrel.shape)
    barrel.span = span
    barrel.rise = rise
    barrel.number_of_barrels, count_source = _resolve_barrel_count(record, options, barrel)
    barrel.inlet_invert_station = 0.0
    barrel.outlet_invert_station = record.length
    barrel.inlet_invert_elevation = record.us_invert
    barrel.outlet_invert_elevation = record.ds_invert
    if record.mannings_n and record.mannings_n > 0:
        barrel.manning_n_top = record.mannings_n
        barrel.manning_n_bottom = record.mannings_n
    barrel.inlet_type = InletType(options.default_inlet_type)
    inlet = _coerce_string(record.raw.get("Inlet Configuration"))
    barrel.inlet_configuration = (
        parse_inlet_configuration(inlet, shape=barrel.shape, material=barrel.material)
        if inlet
        else resolve_v8_inlet_configuration(
            shape=barrel.shape,
            material=barrel.material,
            inlet_type=barrel.inlet_type,
            v8_index=options.default_inlet_edge_type71 or options.default_inlet_edge_type,
        )
    )
    barrel.improved_inlet_edge_type = ImprovedInletEdgeType(options.default_improved_inlet_edge_type)
    return barrel, count_source


def _infer_shape(record: CulvertMaximumRecord, options: Hy8CulvertOptions) -> CulvertShape:
    shape = options.shape_by_flag.get(record.flag)
    if shape is None or shape not in (CulvertShape.CIRCLE, CulvertShape.BOX):
        msg = f"{record.identifier} requires a supported Type or legacy Flags code, received {record.flag!r}"
        raise ValueError(msg)
    return shape


def _resolve_span_rise(record: CulvertMaximumRecord, shape: CulvertShape) -> tuple[float, float]:
    if shape is CulvertShape.CIRCLE:
        if record.width is not None and record.width != record.height:
            msg = f"{record.identifier} circular Diam_Width differs from Height"
            raise ValueError(msg)
        return record.height, record.height
    if record.width is None or not math.isfinite(record.width) or record.width <= 0:
        msg = f"{record.identifier} box requires a positive finite Diam_Width or Width"
        raise ValueError(msg)
    return record.width, record.height


def _resolve_barrel_count(
    record: CulvertMaximumRecord, options: Hy8CulvertOptions, barrel: CulvertBarrel
) -> tuple[int, str]:
    if options.barrel_count_builder is not None:
        count, source = options.barrel_count_builder(record, options), "override"
    elif record.number_of_barrels is not None:
        count, source = record.number_of_barrels, "source"
    elif record.area_culv is not None:
        area = math.pi * (barrel.rise / 2) ** 2 if barrel.shape is CulvertShape.CIRCLE else barrel.span * barrel.rise
        ratio = record.area_culv / area
        if not math.isfinite(ratio) or not math.isclose(ratio, round(ratio)):
            msg = f"{record.identifier} ambiguous Area_Culv, supply Num_barrels"
            raise ValueError(msg)
        count, source = round(ratio), "derived Area_Culv"
    else:
        count, source = options.default_number_of_barrels, "default"
    if isinstance(count, bool) or not math.isfinite(count) or count < 1 or not float(count).is_integer():
        msg = f"{record.identifier} requires a positive integer barrel count"
        raise ValueError(msg)
    return int(count), source


def _resolve_material(record: CulvertMaximumRecord, options: Hy8CulvertOptions) -> CulvertMaterial:
    material = _coerce_string(record.raw.get("Material")).upper().replace("-", "_").replace(" ", "_")
    if not material:
        return options.material_by_flag.get(record.flag, options.default_material)
    aliases = {
        "CSP": "CORRUGATED_STEEL",
        "RCP": "CONCRETE",
        "CONCRETE_PIPE": "CONCRETE",
        "CONCRETE_BOX": "CONCRETE",
        "SMOOTH_HDPE": "HDPE",
    }
    try:
        return CulvertMaterial[aliases.get(material, material)]
    except KeyError as exc:
        msg = f"{record.identifier} unknown Material {material!r}"
        raise ValueError(msg) from exc


def _build_notes(
    record: CulvertMaximumRecord, options: Hy8CulvertOptions, crossing: CulvertCrossing, count_source: str
) -> str:
    barrel = crossing.culverts[0]
    material_source = "source" if _coerce_string(record.raw.get("Material")) else "configured default"
    inlet_source = "source" if _coerce_string(record.raw.get("Inlet Configuration")) else "configured default"
    n_source = "source" if record.mannings_n is not None else "HY-8 default"
    blockage = "unknown, assumed zero" if record.blockage_percent is None else "0"
    entries = [
        f"row={record.row_index}",
        f"run={record.trim_runcode}",
        f"internalName={record.internal_name}",
        f"chan={record.chan_id}",
        "Independent maxima, screening only",
        f"Q={record.flow_q} m3/s ({'override flow builder' if options.flow_builder else 'design'})",
        f"DS_h={record.ds_headwater} m",
        f"type={record.flag}",
        f"span={barrel.span} m, rise={barrel.rise} m, length={record.length} m",
        f"barrels={barrel.number_of_barrels} ({count_source})",
        f"material={barrel.material.name} ({material_source})",
        f"inlet={barrel.inlet_configuration.value} ({inlet_source})",
        f"Manning n top/bottom={barrel.resolved_manning_values()} ({n_source})",
        f"pBlockage={blockage}",
        f"road width={'override' if options.roadway_width_builder else 'assumed'}",
        f"crest={'override' if options.roadway_crest_builder else 'assumed'}",
        "TUFLOW loss coefficients excluded",
    ]
    if record.slope_percent is not None:
        entries.append(f"pSlope={record.slope_percent}")
    return "; ".join(entries)


__all__ = [
    "CulvertMaximumRecord",
    "Hy8CulvertOptions",
    "build_crossing_from_record",
    "maximums_dataframe_to_crossings",
    "maximums_dataframe_to_project",
]
