"""Bounded conversion from workflow definitions to public ``culvert_solver`` objects."""

from culvert_solver import (
    CONCRETE_BOX,
    CONCRETE_PIPE,
    CORRUGATED_STEEL,
    HORIZONTAL_ELLIPSE_CONCRETE_SQUARE_EDGE,
    HORIZONTAL_ELLIPSE_LOSS_SQUARE_EDGE,
    SMOOTH_HDPE,
    CircularGeometry,
    CulvertBarrel,
    CulvertCrossing,
    CulvertGroup,
    CulvertMaterial,
    HorizontalEllipseGeometry,
    RectangularGeometry,
    RoadwayCrestPoint,
    RoadwayCrestProfile,
    RoadwayOvertoppingInput,
    RoadwayProfileWeir,
    RoadwaySurface,
    RoadwayWeir,
    resolve_manning_roughness,
)

from ...classes.culvert.crossing import (
    BarrelDefinition,
    CircularBarrelDefinition,
    CrossingDefinition,
    CulvertGroupDefinition,
    CulvertMaterialName,
    HorizontalEllipseBarrelDefinition,
    RectangularBarrelDefinition,
    RoadwayDefinition,
    RoadwayOvertoppingDefinition,
    RoadwayProfileDefinition,
    RoadwaySurfaceName,
)

_MATERIALS: dict[CulvertMaterialName, CulvertMaterial] = {
    CulvertMaterialName.CONCRETE_BOX: CONCRETE_BOX,
    CulvertMaterialName.CONCRETE_PIPE: CONCRETE_PIPE,
    CulvertMaterialName.CORRUGATED_STEEL: CORRUGATED_STEEL,
    CulvertMaterialName.SMOOTH_HDPE: SMOOTH_HDPE,
}

_ROADWAY_SURFACES: dict[RoadwaySurfaceName, RoadwaySurface] = {
    RoadwaySurfaceName.PAVED: RoadwaySurface.PAVED,
    RoadwaySurfaceName.GRAVEL: RoadwaySurface.GRAVEL,
}


def build_solver_barrel(definition: BarrelDefinition) -> CulvertBarrel:
    """Convert a workflow barrel definition to the authoritative solver model."""
    definition_value: object = definition
    if isinstance(definition_value, HorizontalEllipseBarrelDefinition):
        return CulvertBarrel(
            geometry=HorizontalEllipseGeometry(definition_value.span_mm / 1000, definition_value.rise_mm / 1000),
            length=definition_value.length,
            inlet_invert=definition_value.inlet_invert,
            outlet_invert=definition_value.outlet_invert,
            roughness=definition_value.roughness,
            roughness_selection=resolve_manning_roughness(
                CONCRETE_PIPE, override=definition_value.roughness, override_source=definition_value.roughness_source
            ),
            material=CONCRETE_PIPE,
            inlet_coefficients=HORIZONTAL_ELLIPSE_CONCRETE_SQUARE_EDGE,
            entrance_loss_coefficient=HORIZONTAL_ELLIPSE_LOSS_SQUARE_EDGE,
            label=definition_value.label,
        )
    if isinstance(definition_value, RectangularBarrelDefinition):
        typed_definition: BarrelDefinition = definition_value
        geometry = RectangularGeometry.from_mm(definition_value.span_mm, definition_value.rise_mm)
    elif isinstance(  # pyright: ignore[reportUnnecessaryIsInstance]
        definition_value, CircularBarrelDefinition
    ):
        typed_definition = definition_value
        geometry = CircularGeometry.from_mm(definition_value.diameter_mm)
    else:
        msg = f"Unsupported barrel definition type: {type(definition_value).__name__}"
        raise TypeError(msg)
    material = _MATERIALS[typed_definition.material]
    if isinstance(typed_definition, CircularBarrelDefinition):
        selection = resolve_manning_roughness(
            material,
            override=typed_definition.roughness,
            override_source=typed_definition.roughness_source,
            nominal_diameter_mm=typed_definition.diameter_mm,
            csp_corrugation=typed_definition.csp_corrugation,
            allow_documented_fallback=typed_definition.allow_documented_fallback,
        )
    else:
        selection = resolve_manning_roughness(
            material, override=typed_definition.roughness, override_source=typed_definition.roughness_source
        )
    return CulvertBarrel(
        geometry=geometry,
        length=typed_definition.length,
        inlet_invert=typed_definition.inlet_invert,
        outlet_invert=typed_definition.outlet_invert,
        roughness=selection.value,
        roughness_selection=selection,
        material=material,
        label=typed_definition.label,
    )


def build_solver_group(definition: CulvertGroupDefinition) -> CulvertGroup:
    """Convert one workflow group definition to a solver group."""
    return CulvertGroup(
        barrel=build_solver_barrel(definition.barrel),
        quantity=definition.quantity,
    )


def _solver_surface(surface: RoadwaySurfaceName | None) -> RoadwaySurface | None:
    return None if surface is None else _ROADWAY_SURFACES[surface]


def build_solver_roadway(definition: RoadwayOvertoppingDefinition) -> RoadwayOvertoppingInput:
    """Convert a workflow roadway definition to the authoritative public solver model."""
    roadway_value: object = definition
    # Keep runtime rejection for callers outside the typed API.
    if not isinstance(roadway_value, (RoadwayDefinition, RoadwayProfileDefinition)):  # pyright: ignore[reportUnnecessaryIsInstance]
        msg = f"Unsupported roadway definition type: {type(roadway_value).__name__}"
        raise TypeError(msg)
    if isinstance(definition, RoadwayDefinition):
        return RoadwayWeir(
            crest_elevation=definition.crest_elevation,
            crest_length=definition.crest_length,
            discharge_coefficient=definition.discharge_coefficient,
            label=definition.label,
            surface=_solver_surface(definition.surface),
        )
    profile = RoadwayCrestProfile(
        tuple(RoadwayCrestPoint(station=point.station, elevation=point.elevation) for point in definition.points)
    )
    return RoadwayProfileWeir(
        profile=profile,
        discharge_coefficient=definition.discharge_coefficient,
        label=definition.label,
        surface=_solver_surface(definition.surface),
    )


def build_solver_crossing(definition: CrossingDefinition) -> CulvertCrossing:
    """Convert a complete crossing through the public ``culvert_solver`` boundary."""
    roadway = None if definition.roadway is None else build_solver_roadway(definition.roadway)
    return CulvertCrossing(
        groups=tuple(build_solver_group(group) for group in definition.groups),
        roadway=roadway,
    )
