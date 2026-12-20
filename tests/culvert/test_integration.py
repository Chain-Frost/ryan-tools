"""Focused integration tests for the ryan-tools/culvert_solver boundary."""

from dataclasses import replace
from typing import Any, cast

import pytest
from culvert_solver import (
    CircularGeometry,
    CspCorrugation,
    CulvertCrossing,
    InvalidInputError,
    ManningChannelTailwater,
    RectangularChannel,
    SourceReference,
)

from ryan_library.classes.culvert import (
    CircularBarrelDefinition,
    CrossingDefinition,
    CulvertGroupDefinition,
    CulvertMaterialName,
    HorizontalEllipseBarrelDefinition,
    RectangularBarrelDefinition,
    Scenario,
)
from ryan_library.functions.culvert.adapter import build_solver_barrel, build_solver_crossing
from ryan_library.functions.culvert.export import scenario_result_record
from ryan_library.orchestrators.culvert.solve import solve_crossing_scenario


def _crossing(*, diameter_mm: float = 1200.0, quantity: int = 3) -> CrossingDefinition:
    return CrossingDefinition(
        name="Crossing A",
        groups=(
            CulvertGroupDefinition(
                name="Pipes",
                quantity=quantity,
                barrel=CircularBarrelDefinition(
                    diameter_mm=diameter_mm,
                    length=40.0,
                    inlet_invert=10.0,
                    outlet_invert=9.5,
                    roughness=0.013,
                    material=CulvertMaterialName.CONCRETE_PIPE,
                ),
            ),
        ),
    )


def test_adapter_builds_public_solver_crossing() -> None:
    solver_crossing = build_solver_crossing(_crossing())

    assert isinstance(solver_crossing, CulvertCrossing)
    assert solver_crossing.total_barrels == 3
    assert isinstance(solver_crossing.groups[0].barrel.geometry, CircularGeometry)
    assert solver_crossing.groups[0].barrel.geometry.diameter == 1.2


def test_forward_solve_retains_solver_result_and_notices() -> None:
    result = solve_crossing_scenario(
        _crossing(),
        Scenario(name="Design", discharge=6.0, tailwater=10.0),
    )

    assert result.hydraulic_result.total_discharge == 6.0
    assert result.hydraulic_result.headwater_elevation > 10.0
    assert result.hydraulic_result.group_results[0].barrel_discharge == 2.0
    assert "representative_barrel_equal_flow" in result.applicability_codes


def test_machine_record_retains_warning_messages_sources_and_solver_detail() -> None:
    result = solve_crossing_scenario(
        _crossing(),
        Scenario(name="Extreme", discharge=50.0, tailwater=10.0),
    )

    record = scenario_result_record(result)
    warnings = cast("list[dict[str, Any]]", record["warnings"])
    notices = cast("list[dict[str, Any]]", record["applicability_notices"])
    groups = cast("list[dict[str, Any]]", record["group_results"])
    group = groups[0]

    assert warnings[0]["message"]
    assert notices[0]["source"]["source_id"]
    assert group["critical_depth_m"] > 0.0
    assert "normal_depth_m" in group
    assert "adopted_roughness_manning_n" in group
    assert "inlet_coefficient_selection" in group
    assert "entrance_loss_selection" in group
    assert "exit_loss_selection" in group
    assert "outlet_control_losses" in group
    assert "convergence" in group
    assert "headwater_convergence" in record


def test_csp_roughness_default_and_override() -> None:
    definition = CircularBarrelDefinition(
        diameter_mm=1200,
        length=40,
        inlet_invert=10,
        outlet_invert=9.5,
        material=CulvertMaterialName.CORRUGATED_STEEL,
    )
    automatic = build_solver_barrel(definition)
    assert automatic.roughness == pytest.approx(0.020)
    assert automatic.roughness_source is not None
    assert automatic.roughness_notices
    assert build_solver_barrel(replace(definition, diameter_mm=900)).roughness == pytest.approx(0.018)
    assert build_solver_barrel(
        replace(definition, csp_corrugation=CspCorrugation.PITCH_75_DEPTH_25)
    ).roughness == pytest.approx(0.023)

    source = SourceReference("project", "Manufacturer data", "1", "Table 1", None, "Project pipe")
    explicit = build_solver_barrel(replace(definition, roughness=0.031, roughness_source=source))
    assert explicit.roughness == pytest.approx(0.031)
    assert explicit.roughness_source == source
    assert explicit.roughness_selection_basis.value == "user_override"

    unsupported = replace(definition, diameter_mm=1000)
    with pytest.raises(InvalidInputError):
        build_solver_barrel(unsupported)
    assert build_solver_barrel(replace(unsupported, allow_documented_fallback=True)).roughness == pytest.approx(0.024)


def test_csp_default_provenance_survives_solve_and_export() -> None:
    crossing = _crossing(quantity=1)
    group = crossing.groups[0]
    assert isinstance(group.barrel, CircularBarrelDefinition)
    barrel = replace(group.barrel, material=CulvertMaterialName.CORRUGATED_STEEL, roughness=None)
    crossing = replace(crossing, groups=(replace(group, barrel=barrel),))
    result = solve_crossing_scenario(crossing, Scenario(name="Design", discharge=1.0, tailwater=10.0))
    groups = cast("list[dict[str, Any]]", scenario_result_record(result)["group_results"])
    assert groups[0]["adopted_roughness_manning_n"] == pytest.approx(0.020)
    assert groups[0]["roughness_selection_basis"] == "mrwa_csp_table"
    assert groups[0]["roughness_source"]["source_id"]
    assert groups[0]["roughness_notices"]


def test_tailwater_project_sources_survive_export() -> None:
    source = SourceReference("survey", "Survey", "1", "Sheet 1", None, "Receiving channel")
    boundary = ManningChannelTailwater(
        section=RectangularChannel(bottom_width=4.0),
        channel_invert_elevation=9.5,
        roughness=0.035,
        friction_slope=0.005,
        roughness_source=source,
        slope_source=source,
        geometry_source=source,
        channel_invert_source=source,
    )
    result = solve_crossing_scenario(_crossing(), Scenario(name="Design", discharge=6.0, tailwater=boundary))
    record = cast("dict[str, Any]", scenario_result_record(result)["tailwater_resolution"])
    for key in ("roughness_source", "slope_source", "geometry_source", "channel_invert_source"):
        assert record[key]["source_id"] == "survey"


def test_explicit_box_and_elliptical_roughness_sources_are_retained() -> None:
    source = SourceReference("project", "Manufacturer data", "1", "Table 1", None, "Project culvert")
    for definition in (
        RectangularBarrelDefinition(1200, 900, 30, 10, 9.5, 0.015, roughness_source=source),
        HorizontalEllipseBarrelDefinition(
            1200, 900, 30, 10, 9.5, 0.015, "square_edge_headwall", roughness_source=source
        ),
    ):
        barrel = build_solver_barrel(definition)
        assert barrel.roughness == pytest.approx(0.015)
        assert barrel.roughness_source == source
        assert barrel.roughness_selection_basis.value == "user_override"
