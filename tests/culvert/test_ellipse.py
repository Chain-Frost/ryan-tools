"""Bounded concrete ellipse integration with independent source/geometry checks."""

import json
from math import pi
from pathlib import Path

import pytest
from culvert_solver import (
    TailwaterCondition,
    solve_barrel_discharge_for_headwater,
    solve_barrel_hydraulics,
)

from ryan_library.classes.culvert import (
    CrossingDefinition,
    CulvertGroupDefinition,
    CulvertProject,
    DesignCriteria,
    HorizontalEllipseBarrelDefinition,
    Scenario,
)
from ryan_library.functions.culvert.adapter import build_solver_barrel
from ryan_library.functions.culvert.assessment import assess_scenario
from ryan_library.functions.culvert.config import export_project_json, load_project_json
from ryan_library.functions.culvert.export import crossing_definition_record, scenario_result_record
from ryan_library.orchestrators.culvert.analyse import analyse_project


def _definition() -> HorizontalEllipseBarrelDefinition:
    return HorizontalEllipseBarrelDefinition(
        span_mm=2000,
        rise_mm=1000,
        length=20,
        inlet_invert=1,
        outlet_invert=0.8,
        roughness=0.013,
        physical_inlet="square_edge_headwall",
    )


def test_native_forward_inverse_and_project_round_trip(tmp_path: Path) -> None:
    definition = _definition()
    barrel = build_solver_barrel(definition)
    forward = solve_barrel_hydraulics(barrel, 1, 0.8)
    inverse = solve_barrel_discharge_for_headwater(barrel, forward.headwater_elevation, 0.8)
    # Numerical regression, not independent HY-8 acceptance; 1e-6 m/m3/s gates.
    assert forward.headwater_elevation == pytest.approx(1.556387336974289, abs=1e-6)
    assert inverse == pytest.approx(1, abs=1e-6)
    crossing = CrossingDefinition("Ellipse", (CulvertGroupDefinition("Concrete", definition),), source="synthetic")
    project = CulvertProject("Ellipse", (crossing,), (Scenario("Design", 1, TailwaterCondition(0.8)),))
    restored = load_project_json(export_project_json(project, tmp_path / "project.json"))
    assert restored == project
    record = crossing_definition_record(restored.crossings[0])
    assert record["groups"] == [
        {
            "name": "Concrete",
            "quantity": 1,
            "barrel": {
                "shape": "horizontal_ellipse",
                "span_mm": 2000,
                "rise_mm": 1000,
                "physical_inlet": "square_edge_headwall",
                "length_m": 20,
                "inlet_invert_m": 1,
                "outlet_invert_m": 0.8,
                "roughness": 0.013,
                "material": "concrete_pipe",
                "label": "",
            },
        }
    ]
    result = analyse_project(restored)[0]
    payload = scenario_result_record(result)
    text = json.dumps(payload)
    assert "FHWA-HDS5-2012-TABLE-A2" in text
    assert "FHWA-HDS5-2012-TABLE-C2" in text
    assert payload["warning_codes"] == list(result.warning_codes)
    assert result.hydraulic_result.total_discharge == pytest.approx(1)


def test_high_head_warning_is_preserved() -> None:
    crossing = CrossingDefinition("Ellipse", (CulvertGroupDefinition("Concrete", _definition()),))
    project = CulvertProject("Ellipse", (crossing,), (Scenario("High head", 10, 0.8),))
    result = analyse_project(project)[0]
    assert "inlet_control_high_head_extension" in result.warning_codes
    payload = scenario_result_record(result)
    assert "inlet_control_high_head_extension" in json.dumps(payload)
    depth = result.hydraulic_result.group_results[0].barrel_result.headwater_depth
    # Independent HDS-5 A.3 SI calculation: A=pi*span*rise/4, Ku=1.811,
    # Table A.2 c=.0398, Y=.67, slope correction=-.5 for slope .01.
    expected_ratio = 0.0398 * (1.811 * 10 / (pi / 2)) ** 2 + 0.67 - 0.5 * 0.01
    assert depth == pytest.approx(expected_ratio, abs=1e-6)
    # Rise=1 m; dividing by span=2 m would wrongly pass this criterion.
    failures = assess_scenario(result, crossing, DesignCriteria(maximum_headwater_ratio=4))
    assert any("HW/D" in reason for reason in failures)
