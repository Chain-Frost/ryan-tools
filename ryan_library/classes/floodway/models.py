"""Typed floodway formation, hydraulic-state, and assessment models."""

from dataclasses import dataclass, field
from enum import StrEnum

from ...functions.hydrology.units import Quantity
from ...functions.numeric_validation import finite_float, nonnegative_float, positive_float


class FloodwayZone(StrEnum):
    """Main Roads WA floodway failure/design zones from the 2006 guide."""

    DOWNSTREAM_TOE = "A"
    DOWNSTREAM_BATTER = "B"
    DOWNSTREAM_SHOULDER = "C"
    PAVEMENT = "D"
    UPSTREAM_BATTER = "E"
    FOUNDATION = "F"


class FloodwayAssessmentLayer(StrEnum):
    """Keep compliance, enhanced checks, and diagnostics explicitly separate."""

    MRWA_COMPLIANCE = "mrwa_compliance"
    ENHANCED_ASSESSMENT = "enhanced_assessment"
    DIAGNOSTIC = "diagnostic"


class FloodwayApplicabilityStatus(StrEnum):
    """Method-level applicability status for floodway calculations."""

    SUPPORTED = "supported"
    LEGACY_REPRODUCTION = "legacy_reproduction"
    NOT_APPLICABLE = "not_applicable"
    SOURCE_DATA_REQUIRED = "source_data_required"
    OUTSIDE_SOURCE_RANGE = "outside_source_range"
    SPECIALIST_REVIEW_REQUIRED = "specialist_review_required"
    TWO_D_VERIFICATION_RECOMMENDED = "two_d_verification_recommended"


class RoadwaySegmentState(StrEnum):
    """Downstream-consumable roadway state mirrored from ``culvert_solver``."""

    INACTIVE = "inactive"
    FREE_UNSUBMERGED = "free_unsubmerged"
    SUPPORTED_SUBMERGED = "supported_submerged"


@dataclass(frozen=True, slots=True)
class Hec23RiprapDesignInput:
    """Selected HEC-23 DG5 riprap properties for downstream-batter assessment."""

    selected_d50_m: float
    uniformity_coefficient: float
    porosity: float
    specific_gravity: float = 2.65
    angle_of_repose_degrees: float = 42.0

    def __post_init__(self) -> None:
        object.__setattr__(self, "selected_d50_m", positive_float(self.selected_d50_m, "selected_d50_m"))
        object.__setattr__(
            self,
            "uniformity_coefficient",
            positive_float(self.uniformity_coefficient, "uniformity_coefficient"),
        )
        porosity = positive_float(self.porosity, "porosity")
        if porosity >= 1.0:
            msg = "porosity must be less than 1.0."
            raise ValueError(msg)
        object.__setattr__(self, "porosity", porosity)
        specific_gravity = positive_float(self.specific_gravity, "specific_gravity")
        if specific_gravity <= 1.0:
            msg = "specific_gravity must be greater than 1.0."
            raise ValueError(msg)
        object.__setattr__(self, "specific_gravity", specific_gravity)
        angle = positive_float(self.angle_of_repose_degrees, "angle_of_repose_degrees")
        if angle >= 90.0:
            msg = "angle_of_repose_degrees must be less than 90."
            raise ValueError(msg)
        object.__setattr__(self, "angle_of_repose_degrees", angle)


@dataclass(frozen=True, slots=True)
class FloodwayFormationZone:
    """One A-F formation zone with geometry/material data known for that zone.

    slope is always the calculation value in m/m. An optional explicit
    slope_declaration is converted to m/m, retaining the original quantity.
    """

    zone: FloodwayZone
    slope: float | None = None
    roughness: float | None = None
    elevation: float | None = None
    hec23_riprap: Hec23RiprapDesignInput | None = None
    label: str = ""
    slope_declaration: Quantity | None = field(default=None, kw_only=True)

    def __post_init__(self) -> None:
        if self.slope_declaration is not None:
            declaration = self.slope_declaration.to("m/m")
            effective = declaration.value_in("m/m")
            if effective is None or (self.slope is not None and self.slope != effective):
                msg = "slope_declaration must agree with the canonical slope (m/m)."
                raise ValueError(msg)
            object.__setattr__(self, "slope_declaration", declaration)
            object.__setattr__(self, "slope", effective)
        if self.slope is not None:
            object.__setattr__(self, "slope", nonnegative_float(self.slope, "slope"))
        if self.roughness is not None:
            object.__setattr__(self, "roughness", positive_float(self.roughness, "roughness"))
        if self.elevation is not None:
            object.__setattr__(self, "elevation", finite_float(self.elevation, "elevation"))
        if self.hec23_riprap is not None and self.zone is not FloodwayZone.DOWNSTREAM_BATTER:
            msg = "HEC-23 overtopping-riprap input is currently supported only for the downstream-batter zone."
            raise ValueError(msg)
        object.__setattr__(self, "label", self.label.strip())


@dataclass(frozen=True, slots=True)
class FloodwayFormation:
    """Cross-road formation description keyed by the Main Roads A-F zones.

    ``crest_flow_length`` is the roadway crest/pavement length in the direction
    of flow used by MRWA Figure 4.5 as ``l`` in the ``H/l`` transition ratio.
    """

    name: str
    zones: tuple[FloodwayFormationZone, ...]
    crest_flow_length: float | None = None
    two_d_verification_reason: str = ""

    def __post_init__(self) -> None:
        name = self.name.strip()
        if not name:
            msg = "name must be nonempty text."
            raise ValueError(msg)
        zones = tuple(self.zones)
        if not zones:
            msg = "zones must contain at least one floodway formation zone."
            raise ValueError(msg)
        identifiers = [zone.zone for zone in zones]
        if len(identifiers) != len(set(identifiers)):
            msg = "Each floodway A-F zone may appear at most once."
            raise ValueError(msg)
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "zones", zones)
        if self.crest_flow_length is not None:
            object.__setattr__(
                self,
                "crest_flow_length",
                positive_float(self.crest_flow_length, "crest_flow_length"),
            )
        object.__setattr__(self, "two_d_verification_reason", self.two_d_verification_reason.strip())

    def get_zone(self, zone: FloodwayZone) -> FloodwayFormationZone | None:
        """Return the requested A-F zone when it is represented in this formation."""
        return next((item for item in self.zones if item.zone is zone), None)


@dataclass(frozen=True, slots=True)
class RoadwaySegmentHydraulicState:
    """Stable floodway-facing snapshot of one public roadway integration result."""

    source_interval_index: int
    interval_start_station: float
    interval_end_station: float
    integration_station: float
    physical_interval_length: float
    effective_length: float
    crest_elevation: float
    upstream_head: float
    downstream_head: float
    discharge: float
    unit_discharge: float
    flow_state: RoadwaySegmentState
    submergence_ratio: float | None = None
    submergence_factor: float | None = None

    def __post_init__(self) -> None:
        if self.source_interval_index < 0:
            msg = "source_interval_index must be non-negative."
            raise ValueError(msg)
        start = finite_float(self.interval_start_station, "interval_start_station")
        end = finite_float(self.interval_end_station, "interval_end_station")
        if end <= start:
            msg = "interval_end_station must be greater than interval_start_station."
            raise ValueError(msg)
        object.__setattr__(self, "interval_start_station", start)
        object.__setattr__(self, "interval_end_station", end)
        object.__setattr__(self, "integration_station", finite_float(self.integration_station, "integration_station"))
        object.__setattr__(
            self, "physical_interval_length", positive_float(self.physical_interval_length, "physical_interval_length")
        )
        object.__setattr__(self, "effective_length", positive_float(self.effective_length, "effective_length"))
        object.__setattr__(self, "crest_elevation", finite_float(self.crest_elevation, "crest_elevation"))
        object.__setattr__(self, "upstream_head", nonnegative_float(self.upstream_head, "upstream_head"))
        object.__setattr__(self, "downstream_head", nonnegative_float(self.downstream_head, "downstream_head"))
        object.__setattr__(self, "discharge", nonnegative_float(self.discharge, "discharge"))
        object.__setattr__(self, "unit_discharge", nonnegative_float(self.unit_discharge, "unit_discharge"))
        if self.submergence_ratio is not None:
            object.__setattr__(
                self, "submergence_ratio", nonnegative_float(self.submergence_ratio, "submergence_ratio")
            )
        if self.submergence_factor is not None:
            object.__setattr__(
                self, "submergence_factor", nonnegative_float(self.submergence_factor, "submergence_factor")
            )


@dataclass(frozen=True, slots=True)
class FloodwayScenarioHydraulics:
    """Floodway-facing hydraulic snapshot for one solved crossing scenario."""

    scenario_name: str
    aep_percent: float | None
    headwater_elevation: float
    tailwater_elevation: float
    roadway_discharge: float
    segments: tuple[RoadwaySegmentHydraulicState, ...]
    total_discharge: float | None = None
    source: str | None = None
    notes: str = ""

    def __post_init__(self) -> None:
        name = self.scenario_name.strip()
        if not name:
            msg = "scenario_name must be nonempty text."
            raise ValueError(msg)
        if self.aep_percent is not None:
            aep = positive_float(self.aep_percent, "aep_percent")
            if aep > 100.0:
                msg = "aep_percent must not exceed 100."
                raise ValueError(msg)
            object.__setattr__(self, "aep_percent", aep)
        object.__setattr__(self, "scenario_name", name)
        object.__setattr__(self, "headwater_elevation", finite_float(self.headwater_elevation, "headwater_elevation"))
        object.__setattr__(self, "tailwater_elevation", finite_float(self.tailwater_elevation, "tailwater_elevation"))
        object.__setattr__(self, "roadway_discharge", nonnegative_float(self.roadway_discharge, "roadway_discharge"))
        object.__setattr__(self, "segments", tuple(self.segments))
        if self.total_discharge is not None:
            object.__setattr__(self, "total_discharge", nonnegative_float(self.total_discharge, "total_discharge"))
        source = None if self.source is None else self.source.strip()
        object.__setattr__(self, "source", source or None)
        object.__setattr__(self, "notes", self.notes.strip())
