"""Explicit run selection, GIS layers and hydraulic criteria for trial PO placement."""

import re
import tomllib
from dataclasses import dataclass, fields
from math import isfinite
from pathlib import Path
from typing import Literal, cast

from pyproj import CRS

from ...functions.tuflow.po_audit import AuditCriteria
from ...functions.tuflow.po_placement import SamplingCriteria
from ...functions.tuflow.po_vector_units import VectorQuantity


@dataclass(frozen=True, slots=True)
class LayerSource:
    """One named source layer in a read-only GeoPackage."""

    path: Path
    layer: str


@dataclass(frozen=True, slots=True)
class PoAuditLayer:
    """Explicit source layer and persistent line identifier."""

    source: LayerSource
    role: Literal["existing", "proposed"]
    id_field: str = "Label"
    native_po: bool = True

    def __post_init__(self) -> None:
        if self.role not in ("existing", "proposed") or not self.id_field.strip():
            msg = "Describe the layer as existing or proposed and supply its line ID field."
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class PoAuditConfig:
    """Resolved inputs and thresholds for a multi-time audit."""

    xmdf: Path
    mesh: Path
    result_crs: CRS
    times_hours: tuple[float, ...]
    layers: tuple[PoAuditLayer, ...]
    criteria: AuditCriteria
    output_directory: Path


@dataclass(frozen=True, slots=True)
class PoPlacementConfig:
    """Resolved and validated parameters for one PO placement trial."""

    configuration: Path
    project_root: Path
    run_id: str
    xmdf: Path
    mesh: Path
    project_crs: CRS
    result_crs: CRS
    time_hours: float
    confirm_result_si: bool
    channels: LayerSource
    channel_id_field: str
    station_mode: str
    stations: LayerSource | None
    station_id_field: str | None
    station_channel_field: str | None
    output_directory: Path
    output_layer: str
    prefix: str
    prior_register: Path | None
    existing_po: tuple[LayerSource, ...]
    criteria_rationale: str
    criteria: SamplingCriteria


def _table(value: object, keys: set[str], context: str) -> dict[str, object]:
    if not isinstance(value, dict):
        msg = f"{context} must be a TOML table"
        raise ValueError(msg)
    table = cast("dict[str, object]", value)
    unknown = sorted(table.keys() - keys)
    if unknown:
        msg = f"Unknown settings in {context}: {', '.join(unknown)}"
        raise ValueError(msg)
    return table


def _required_text(value: object, name: str) -> str:
    if not isinstance(value, str) or not value.strip() or any(ord(character) < 32 for character in value):
        msg = f"{name} must be nonempty text without control characters"
        raise ValueError(msg)
    return value.strip()


def _number(value: object, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float) or not isfinite(value):
        msg = f"{name} must be a finite number"
        raise ValueError(msg)
    return float(value)


def _path(value: object, base: Path, *, name: str, suffix: str = "", input_file: bool = True) -> Path:
    candidate = (base / Path(_required_text(value, name)).expanduser()).absolute()
    if suffix and candidate.suffix.casefold() != suffix:
        msg = f"{name} must be a {suffix} path: {candidate}"
        raise ValueError(msg)
    if input_file and not candidate.is_file():
        msg = f"{name} does not exist or is not a file: {candidate}"
        raise FileNotFoundError(msg)
    return candidate


def _layer(value: object, base: Path, name: str) -> LayerSource:
    table = _table(value, {"path", "layer"}, name)
    return LayerSource(
        _path(table.get("path"), base, name=f"{name}.path", suffix=".gpkg"),
        _required_text(table.get("layer"), f"{name}.layer"),
    )


def _prefix(value: object, project_root: Path) -> str:
    if value is not None:
        prefix = _required_text(value, "prefix").upper()
        if re.fullmatch(r"[A-Z0-9]{4}", prefix):
            return prefix
        msg = "prefix must be exactly four ASCII letters or digits, for example PARA"
        raise ValueError(msg)
    prefix = re.sub(r"[^A-Z0-9]", "", project_root.name.upper().removeprefix("TUFLOW_"))[:4]
    if len(prefix) != 4 or not any(character.isalpha() for character in prefix):
        msg = "Could not derive a meaningful four-character project prefix. Supply prefix = 'PARA'."
        raise ValueError(msg)
    return prefix


def _criteria(value: object) -> SamplingCriteria:
    names = {field.name for field in fields(SamplingCriteria)}
    table = _table(value, names, "criteria")
    min_samples = table.get("min_samples")
    if isinstance(min_samples, bool) or not isinstance(min_samples, int):
        msg = "criteria.min_samples must be an integer"
        raise ValueError(msg)
    vector_quantity = table.get("min_vector_quantity")
    if vector_quantity is not None and vector_quantity not in ("velocity", "unit_discharge"):
        msg = "criteria.min_vector_quantity must be velocity or unit_discharge"
        raise ValueError(msg)
    return SamplingCriteria(
        radius_m=_number(table.get("radius_m"), "criteria.radius_m"),
        spacing_m=_number(table.get("spacing_m"), "criteria.spacing_m"),
        cell_size_m=_number(table.get("cell_size_m"), "criteria.cell_size_m"),
        min_depth_m=_number(table.get("min_depth_m"), "criteria.min_depth_m"),
        min_vector_magnitude=_number(table.get("min_vector_magnitude"), "criteria.min_vector_magnitude"),
        min_coverage=_number(table.get("min_coverage"), "criteria.min_coverage"),
        min_coherence=_number(table.get("min_coherence"), "criteria.min_coherence"),
        min_samples=min_samples,
        min_crossing_cells=_number(table.get("min_crossing_cells"), "criteria.min_crossing_cells"),
        geometry_tolerance_m=_number(table.get("geometry_tolerance_m"), "criteria.geometry_tolerance_m"),
        min_vector_quantity=cast("VectorQuantity | None", vector_quantity),
    )


def read_po_config(path: Path) -> PoPlacementConfig:
    """Read a trial TOML; interpret all relative paths beside the config file."""
    path = path.expanduser().absolute()
    with path.open("rb") as stream:
        contents = tomllib.load(stream)
    table = _table(
        contents,
        {
            "project_root",
            "run_id",
            "xmdf",
            "mesh",
            "project_crs",
            "result_crs",
            "time_hours",
            "confirm_result_si",
            "channels",
            "channel_id_field",
            "station_mode",
            "stations",
            "station_id_field",
            "station_channel_field",
            "output_directory",
            "output_layer",
            "prefix",
            "prior_register",
            "existing_po",
            "criteria_rationale",
            "criteria",
        },
        "PO placement config",
    )
    base = path.parent
    project_root = _path(table.get("project_root"), base, name="project_root", input_file=False)
    if not project_root.is_dir():
        msg = f"project_root is not a directory: {project_root}"
        raise NotADirectoryError(msg)
    mode = _required_text(table.get("station_mode"), "station_mode")
    station_fields = ("stations", "station_id_field", "station_channel_field")
    if mode not in {"polygon", "points"}:
        msg = "station_mode must be 'polygon' or 'points'"
        raise ValueError(msg)
    if mode == "polygon" and any(field in table for field in station_fields):
        msg = "station_mode = 'polygon' cannot be combined with station point settings"
        raise ValueError(msg)
    if table.get("confirm_result_si") is not True:
        msg = "confirm_result_si = true is required after confirming source units and vector axes"
        raise ValueError(msg)
    project_crs = CRS(_required_text(table.get("project_crs"), "project_crs"))
    result_crs = CRS(_required_text(table.get("result_crs"), "result_crs"))
    if (
        not project_crs.is_projected
        or len(project_crs.axis_info) != 2
        or {axis.direction for axis in project_crs.axis_info} != {"east", "north"}
        or any(axis.unit_conversion_factor != 1 for axis in project_crs.axis_info)
    ):
        msg = "project_crs must be a projected east/north CRS with metre units"
        raise ValueError(msg)
    if not result_crs.equals(project_crs, ignore_axis_order=True):
        msg = "result_crs must match project_crs. This trial does not reproject hydraulic vectors."
        raise ValueError(msg)
    output_layer = _required_text(table.get("output_layer"), "output_layer")
    if not re.fullmatch(r"2d_po_[A-Za-z0-9_]+_L", output_layer, re.IGNORECASE):
        msg = "output_layer must use the TUFLOW line naming convention, for example '2d_po_PARA_L'"
        raise ValueError(msg)
    existing = table.get("existing_po", [])
    if not isinstance(existing, list):
        msg = "existing_po must be an array of tables"
        raise ValueError(msg)
    prior = table.get("prior_register")
    return PoPlacementConfig(
        configuration=path,
        project_root=project_root,
        run_id=_required_text(table.get("run_id"), "run_id"),
        xmdf=_path(table.get("xmdf"), base, name="xmdf", suffix=".xmdf"),
        mesh=_path(table.get("mesh"), base, name="mesh", suffix=".2dm"),
        project_crs=project_crs,
        result_crs=result_crs,
        time_hours=_number(table.get("time_hours"), "time_hours"),
        confirm_result_si=True,
        channels=_layer(table.get("channels"), base, "channels"),
        channel_id_field=_required_text(table.get("channel_id_field"), "channel_id_field"),
        station_mode=mode,
        stations=_layer(table.get("stations"), base, "stations") if mode == "points" else None,
        station_id_field=_required_text(table.get("station_id_field"), "station_id_field")
        if mode == "points"
        else None,
        station_channel_field=(
            _required_text(table.get("station_channel_field"), "station_channel_field") if mode == "points" else None
        ),
        output_directory=_path(table.get("output_directory"), base, name="output_directory", input_file=False),
        output_layer=output_layer,
        prefix=_prefix(table.get("prefix"), project_root),
        prior_register=_path(prior, base, name="prior_register", suffix=".csv") if prior is not None else None,
        existing_po=tuple(_layer(entry, base, "existing_po") for entry in cast("list[object]", existing)),
        criteria_rationale=_required_text(table.get("criteria_rationale"), "criteria_rationale"),
        criteria=_criteria(table.get("criteria")),
    )


def _audit_layer(value: object, base: Path) -> PoAuditLayer:
    table = _table(value, {"path", "layer", "role", "id_field", "native_po"}, "audit layers")
    role = table.get("role")
    native_po = table.get("native_po", True)
    if role != "existing" and role != "proposed":
        msg = "Each audit layer role must be 'existing' or 'proposed'."
        raise ValueError(msg)
    if not isinstance(native_po, bool):
        msg = "Each audit layer's native_po setting must be true or false."
        raise ValueError(msg)
    source = _layer({name: table.get(name) for name in ("path", "layer")}, base, "layers")
    return PoAuditLayer(
        source,
        cast('Literal["existing", "proposed"]', role),
        _required_text(table.get("id_field", "Label"), "layers.id_field"),
        native_po,
    )


def _audit_criteria(value: object) -> AuditCriteria:
    table = _table(value, {field.name for field in fields(AuditCriteria)}, "criteria")
    probe_limit = table.get("max_probes", 10_000)
    if type(probe_limit) is not int:
        msg = "criteria.max_probes must be a positive integer."
        raise ValueError(msg)
    return AuditCriteria(
        max_step_m=_number(table.get("max_step_m"), "criteria.max_step_m"),
        min_depth_m=_number(table.get("min_depth_m"), "criteria.min_depth_m"),
        min_coverage=_number(table.get("min_coverage"), "criteria.min_coverage"),
        significant_flow_m3s=_number(table.get("significant_flow_m3s"), "criteria.significant_flow_m3s"),
        bypass_extension_m=_number(table.get("bypass_extension_m", 0.0), "criteria.bypass_extension_m"),
        max_probes=probe_limit,
    )


def read_po_audit_config(path: Path) -> PoAuditConfig:
    """Load the audit TOML and resolve its paths relative to the TOML file."""
    path = path.expanduser().absolute()
    with path.open("rb") as stream:
        table = _table(
            tomllib.load(stream),
            {
                "xmdf",
                "mesh",
                "result_crs",
                "confirm_result_si",
                "times_hours",
                "layers",
                "criteria",
                "output_directory",
            },
            "PO audit config",
        )
    if table.get("confirm_result_si") is not True:
        msg = "confirm_result_si = true is required after confirming source units and vector axes"
        raise ValueError(msg)
    times, layers = table.get("times_hours"), table.get("layers")
    if not isinstance(times, list) or not times or not isinstance(layers, list) or not layers:
        msg = "Choose native times in times_hours and include at least one [[layers]] table."
        raise ValueError(msg)
    base = path.parent
    return PoAuditConfig(
        xmdf=_path(table.get("xmdf"), base, name="xmdf", suffix=".xmdf"),
        mesh=_path(table.get("mesh"), base, name="mesh", suffix=".2dm"),
        result_crs=CRS(_required_text(table.get("result_crs"), "result_crs")),
        times_hours=tuple(_number(time, "times_hours") for time in cast("list[object]", times)),
        layers=tuple(_audit_layer(layer, base) for layer in cast("list[object]", layers)),
        criteria=_audit_criteria(table.get("criteria")),
        output_directory=_path(table.get("output_directory"), base, name="output_directory", input_file=False),
    )
