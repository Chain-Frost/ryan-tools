"""Typed crossing definitions owned by the culvert workflow layer."""

from dataclasses import dataclass
from enum import StrEnum
from itertools import pairwise
from math import isfinite
from typing import TypeAlias

from culvert_solver import CspCorrugation, SourceReference


class CulvertMaterialName(StrEnum):
    """Supported solver material selections for the first workflow increment."""

    CONCRETE_BOX = "concrete_box"
    CONCRETE_PIPE = "concrete_pipe"
    CORRUGATED_STEEL = "corrugated_steel"
    SMOOTH_HDPE = "smooth_hdpe"


class RoadwaySurfaceName(StrEnum):
    """Roadway surfaces supported by the upstream submergence relationship."""

    PAVED = "paved"
    GRAVEL = "gravel"


def _positive(value: float, name: str) -> float:
    result = float(value)
    if not isfinite(result) or result <= 0.0:
        msg = f"{name} must be finite and strictly positive."
        raise ValueError(msg)
    return result


def _finite(value: float, name: str) -> float:
    result = float(value)
    if not isfinite(result):
        msg = f"{name} must be finite."
        raise ValueError(msg)
    return result


def _nonempty(value: str, name: str) -> str:
    result = value.strip()
    if not result:
        msg = f"{name} must be nonempty text."
        raise ValueError(msg)
    return result


@dataclass(frozen=True, slots=True)
class RectangularBarrelDefinition:
    """Rectangular culvert barrel definition using internal dimensions in millimetres."""

    span_mm: float
    rise_mm: float
    length: float
    inlet_invert: float
    outlet_invert: float
    roughness: float
    material: CulvertMaterialName = CulvertMaterialName.CONCRETE_BOX
    label: str = ""
    roughness_source: SourceReference | None = None

    def __post_init__(self) -> None:
        if self.material is not CulvertMaterialName.CONCRETE_BOX:
            msg = "Rectangular barrels currently require material='concrete_box'."
            raise ValueError(msg)
        object.__setattr__(self, "span_mm", _positive(self.span_mm, "span_mm"))
        object.__setattr__(self, "rise_mm", _positive(self.rise_mm, "rise_mm"))
        object.__setattr__(self, "length", _positive(self.length, "length"))
        inlet = _finite(self.inlet_invert, "inlet_invert")
        outlet = _finite(self.outlet_invert, "outlet_invert")
        if outlet > inlet:
            msg = "outlet_invert must not exceed inlet_invert."
            raise ValueError(msg)
        object.__setattr__(self, "inlet_invert", inlet)
        object.__setattr__(self, "outlet_invert", outlet)
        object.__setattr__(self, "roughness", _positive(self.roughness, "roughness"))
        object.__setattr__(self, "label", self.label.strip())


@dataclass(frozen=True, slots=True)
class CircularBarrelDefinition:
    """Circular culvert barrel definition using internal diameter in millimetres."""

    diameter_mm: float
    length: float
    inlet_invert: float
    outlet_invert: float
    roughness: float | None = None
    material: CulvertMaterialName = CulvertMaterialName.CONCRETE_PIPE
    label: str = ""
    roughness_source: SourceReference | None = None
    csp_corrugation: CspCorrugation | None = None
    allow_documented_fallback: bool = False

    def __post_init__(self) -> None:
        if self.material not in {
            CulvertMaterialName.CONCRETE_PIPE,
            CulvertMaterialName.CORRUGATED_STEEL,
            CulvertMaterialName.SMOOTH_HDPE,
        }:
            msg = "Circular barrels require concrete_pipe, corrugated_steel or smooth_hdpe material."
            raise ValueError(msg)
        object.__setattr__(self, "diameter_mm", _positive(self.diameter_mm, "diameter_mm"))
        object.__setattr__(self, "length", _positive(self.length, "length"))
        inlet = _finite(self.inlet_invert, "inlet_invert")
        outlet = _finite(self.outlet_invert, "outlet_invert")
        if outlet > inlet:
            msg = "outlet_invert must not exceed inlet_invert."
            raise ValueError(msg)
        object.__setattr__(self, "inlet_invert", inlet)
        object.__setattr__(self, "outlet_invert", outlet)
        if self.roughness is not None:
            object.__setattr__(self, "roughness", _positive(self.roughness, "roughness"))
        elif self.roughness_source is not None:
            msg = "roughness_source requires an explicit roughness."
            raise ValueError(msg)
        if self.csp_corrugation is not None and self.material is not CulvertMaterialName.CORRUGATED_STEEL:
            msg = "csp_corrugation requires corrugated_steel material."
            raise ValueError(msg)
        if self.csp_corrugation is not None:
            object.__setattr__(self, "csp_corrugation", CspCorrugation(self.csp_corrugation))
        if not isinstance(self.allow_documented_fallback, bool):
            msg = "allow_documented_fallback must be a boolean."
            raise ValueError(msg)
        object.__setattr__(self, "label", self.label.strip())


@dataclass(frozen=True, slots=True)
class HorizontalEllipseBarrelDefinition:
    """Project-defined mathematical concrete ellipse; dimensions in millimetres."""

    span_mm: float
    rise_mm: float
    length: float
    inlet_invert: float
    outlet_invert: float
    roughness: float
    physical_inlet: str
    material: CulvertMaterialName = CulvertMaterialName.CONCRETE_PIPE
    label: str = ""
    roughness_source: SourceReference | None = None

    def __post_init__(self) -> None:
        if self.material is not CulvertMaterialName.CONCRETE_PIPE:
            msg = "Horizontal ellipses require material='concrete_pipe'."
            raise ValueError(msg)
        if self.physical_inlet != "square_edge_headwall":
            msg = "Horizontal ellipses require explicit physical_inlet='square_edge_headwall'."
            raise ValueError(msg)
        for name in ("span_mm", "rise_mm", "length", "roughness"):
            object.__setattr__(self, name, _positive(getattr(self, name), name))
        if self.span_mm <= self.rise_mm:
            msg = "Horizontal ellipses require span_mm > rise_mm; axes are never rotated."
            raise ValueError(msg)
        inlet = _finite(self.inlet_invert, "inlet_invert")
        outlet = _finite(self.outlet_invert, "outlet_invert")
        if outlet > inlet:
            msg = "outlet_invert must not exceed inlet_invert."
            raise ValueError(msg)
        object.__setattr__(self, "inlet_invert", inlet)
        object.__setattr__(self, "outlet_invert", outlet)
        object.__setattr__(self, "label", self.label.strip())


BarrelDefinition: TypeAlias = RectangularBarrelDefinition | CircularBarrelDefinition | HorizontalEllipseBarrelDefinition


@dataclass(frozen=True, slots=True)
class CulvertGroupDefinition:
    """One named group of hydraulically identical parallel barrels."""

    name: str
    barrel: BarrelDefinition
    quantity: int = 1

    def __post_init__(self) -> None:
        object.__setattr__(self, "name", _nonempty(self.name, "name"))
        quantity: object = self.quantity
        if (
            isinstance(quantity, bool)
            or not isinstance(quantity, int)  # pyright: ignore[reportUnnecessaryIsInstance]
            or quantity <= 0
        ):
            msg = "quantity must be a strictly positive integer."
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class RoadwayDefinition:
    """Constant-elevation roadway-weir definition."""

    crest_elevation: float
    crest_length: float
    discharge_coefficient: float
    label: str = ""
    surface: RoadwaySurfaceName | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "crest_elevation", _finite(self.crest_elevation, "crest_elevation"))
        object.__setattr__(self, "crest_length", _positive(self.crest_length, "crest_length"))
        object.__setattr__(
            self,
            "discharge_coefficient",
            _positive(self.discharge_coefficient, "discharge_coefficient"),
        )
        object.__setattr__(self, "label", self.label.strip())


@dataclass(frozen=True, slots=True)
class RoadwayCrestPointDefinition:
    """One station/elevation coordinate on an irregular roadway crest."""

    station: float
    elevation: float

    def __post_init__(self) -> None:
        object.__setattr__(self, "station", _finite(self.station, "station"))
        object.__setattr__(self, "elevation", _finite(self.elevation, "elevation"))


@dataclass(frozen=True, slots=True)
class RoadwayProfileDefinition:
    """Piecewise-linear roadway crest for upstream irregular-overtopping hydraulics."""

    points: tuple[RoadwayCrestPointDefinition, ...]
    discharge_coefficient: float
    label: str = ""
    surface: RoadwaySurfaceName | None = None

    def __post_init__(self) -> None:
        points = tuple(self.points)
        if len(points) < 2:
            msg = "RoadwayProfileDefinition requires at least two crest points."
            raise ValueError(msg)
        for left, right in pairwise(points):
            if right.station <= left.station:
                msg = "Roadway profile stations must be strictly increasing."
                raise ValueError(msg)
        object.__setattr__(self, "points", points)
        object.__setattr__(
            self,
            "discharge_coefficient",
            _positive(self.discharge_coefficient, "discharge_coefficient"),
        )
        object.__setattr__(self, "label", self.label.strip())

    @property
    def crest_length(self) -> float:
        """Return the horizontal station span of the profile."""
        return self.points[-1].station - self.points[0].station

    @property
    def crest_elevation(self) -> float:
        """Return the minimum profile elevation as a scalar summary."""
        return min(point.elevation for point in self.points)


RoadwayOvertoppingDefinition: TypeAlias = RoadwayDefinition | RoadwayProfileDefinition


@dataclass(frozen=True, slots=True)
class CrossingDefinition:
    """A named crossing made from one or more culvert groups and optional roadway."""

    name: str
    groups: tuple[CulvertGroupDefinition, ...]
    roadway: RoadwayOvertoppingDefinition | None = None
    source: str | None = None
    notes: str = ""

    def __post_init__(self) -> None:
        object.__setattr__(self, "name", _nonempty(self.name, "name"))
        groups = tuple(self.groups)
        if not groups:
            msg = "groups must contain at least one culvert group."
            raise ValueError(msg)
        names = [group.name for group in groups]
        if len(names) != len(set(names)):
            msg = "Culvert group names must be unique within a crossing."
            raise ValueError(msg)
        object.__setattr__(self, "groups", groups)
        source = None if self.source is None else self.source.strip()
        object.__setattr__(self, "source", source or None)
        object.__setattr__(self, "notes", self.notes.strip())
