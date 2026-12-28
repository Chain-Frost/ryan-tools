"""Exercise criterion and ranking evidence through the design workflow."""

import json
from dataclasses import replace
from math import nextafter
from pathlib import Path
from typing import cast

import pytest
from culvert_solver import HydraulicResultStatus, InvalidInputError

from ryan_library.classes.culvert import (
    CircularBarrelDefinition,
    CrossingDefinition,
    CulvertGroupDefinition,
    DesignCandidate,
    DesignCriteria,
    DesignFailureCode,
    DesignRankingKey,
    RectangularBarrelDefinition,
    RoadwayDefinition,
    Scenario,
    ScenarioResult,
)
from ryan_library.functions.culvert.assessment import assess_scenario, scenario_criterion_checks
from ryan_library.functions.culvert.export import export_design_result_json
from ryan_library.orchestrators.culvert import design
from ryan_library.orchestrators.culvert.solve import solve_crossing_scenario


def _box(name: str, *, span_mm: float = 1000.0, quantity: int = 1) -> CrossingDefinition:
    return CrossingDefinition(
        name,
        (CulvertGroupDefinition("Box", RectangularBarrelDefinition(span_mm, 1000, 40, 10, 9.5, 0.015), quantity),),
    )


def test_checks_retain_exact_values_for_mixed_geometry() -> None:
    box = _box("Mixed")
    pipe = CulvertGroupDefinition("Pipe", CircularBarrelDefinition(800, 40, 10.2, 9.7, 0.013), 2)
    crossing = replace(box, groups=(*box.groups, pipe), roadway=RoadwayDefinition(13, 20, 1.7))
    scenario = Scenario("Design", 6.0, 10.0)
    result = solve_crossing_scenario(crossing, scenario)
    hydraulic = result.hydraulic_result
    headwater = hydraulic.headwater_elevation
    headwater_depth = headwater - 10.0
    headwater_ratio = max(headwater_depth, (headwater - 10.2) / 0.8)
    adopted_limit = nextafter(headwater, 0.0)
    assert crossing.roadway is not None
    freeboard = crossing.roadway.crest_elevation - headwater
    criteria = DesignCriteria(
        maximum_barrel_count=3,
        maximum_total_structure_width=2.6,
        maximum_headwater_elevation=adopted_limit,
        maximum_headwater_depth=headwater_depth,
        maximum_headwater_ratio=headwater_ratio,
        minimum_freeboard=freeboard,
        maximum_outlet_velocity=result.maximum_outlet_velocity,
        maximum_roadway_discharge=0.0,
    )

    assessment = design.design_crossing((DesignCandidate("Mixed", crossing),), (scenario,), criteria).assessments[0]
    checks = {check.criterion: check for check in assessment.criterion_checks}
    assert {
        name: (check.measured_value, check.threshold, check.comparison, check.units) for name, check in checks.items()
    } == {
        "maximum_barrel_count": (3, 3, "<=", None),
        "maximum_total_structure_width": (2.6, 2.6, "<=", "m"),
        "require_resolved_result": (hydraulic.status.value, HydraulicResultStatus.UNRESOLVED.value, "!=", None),
        "maximum_headwater_elevation": (headwater, adopted_limit, "<=", "m"),
        "maximum_headwater_depth": (headwater_depth, headwater_depth, "<=", "m"),
        "maximum_headwater_ratio": (headwater_ratio, headwater_ratio, "<=", None),
        "minimum_freeboard": (freeboard, freeboard, ">=", "m"),
        "maximum_outlet_velocity": (result.maximum_outlet_velocity, result.maximum_outlet_velocity, "<=", "m/s"),
        "maximum_roadway_discharge": (0.0, 0.0, "<=", "m3/s"),
    }
    assert all(check.scenario_name == "Design" for check in checks.values())
    assert [check.criterion for check in checks.values() if not check.passed] == ["maximum_headwater_elevation"]
    reason = f"Design: headwater elevation {headwater:.3f} m exceeds {adopted_limit:.3f} m"
    assert assessment.failure_reasons == assess_scenario(result, crossing, criteria) == (reason,)
    assert assessment.failures[0].code is DesignFailureCode.CRITERION
    assert not assessment.passed


def test_freeboard_without_crest_retains_missing_measurement() -> None:
    crossing = _box("No Crest")
    result = solve_crossing_scenario(crossing, Scenario("Design", 0.4, 10.0))
    criteria = DesignCriteria(minimum_freeboard=0.0, require_resolved_result=False)

    (check,) = scenario_criterion_checks(result, crossing, criteria)

    assert check.measured_value is None
    assert check.threshold == 0.0
    assert not check.passed
    assert assess_scenario(result, crossing, criteria) == (
        "Design: minimum freeboard criterion requires a roadway crest",
    )


def test_export_preserves_actual_rank_key_and_solver_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    candidates = (
        DesignCandidate("Two", _box("Two", quantity=2)),
        DesignCandidate("Zulu", _box("Zulu", span_mm=2000)),
        DesignCandidate("Blocked", _box("Blocked", span_mm=500)),
        DesignCandidate("Alpha", _box("Alpha", span_mm=2000)),
        DesignCandidate("Small", _box("Small", span_mm=1125.123456789)),
    )
    scenarios = (Scenario("Design", 0.4, 10.0), Scenario("Review", 0.6, 10.0))

    def solve(crossing: CrossingDefinition, scenario: Scenario) -> ScenarioResult:
        if crossing.name == "Blocked" and scenario.name == "Review":
            msg = "unavailable boundary"
            raise InvalidInputError(msg)
        return solve_crossing_scenario(crossing, scenario)

    monkeypatch.setattr(design, "solve_crossing_scenario", solve)
    result = design.design_crossing(candidates, scenarios, DesignCriteria())

    expected_keys = (
        DesignRankingKey(0, 1.125123456789, 1, "Small"),
        DesignRankingKey(0, 2.0, 1, "Alpha"),
        DesignRankingKey(0, 2.0, 1, "Zulu"),
        DesignRankingKey(0, 2.0, 2, "Two"),
        DesignRankingKey(1, 0.5, 1, "Blocked"),
    )
    assert tuple(assessment.ranking_key for assessment in result.assessments) == expected_keys
    assert result.recommended is result.assessments[0]
    blocked = result.assessments[-1]
    assert blocked.worst_status is HydraulicResultStatus.UNRESOLVED
    (failure,) = blocked.failures
    assert failure.code is DesignFailureCode.SOLVER_FAILURE
    assert failure.scenario_name == "Review"
    assert [check.scenario_name for check in blocked.criterion_checks] == ["Design"]

    payload = export_design_result_json(result, tmp_path / "design_results.json")
    records = cast("list[dict[str, object]]", json.loads(payload.read_text(encoding="utf-8"))["assessments"])
    assert records[0]["ranking_key"] == {
        "feasibility_priority": 0,
        "total_full_area_m2": 1.125123456789,
        "total_barrels": 1,
        "candidate_name": "Small",
    }
    assert records[-1]["criterion_checks"] == [
        {
            "scenario": "Design",
            "criterion": "require_resolved_result",
            "measured_value": blocked.scenario_results[0].hydraulic_result.status.value,
            "threshold": "unresolved",
            "comparison": "!=",
            "units": None,
            "passed": True,
            "failure_reason": None,
        }
    ]
    assert records[-1]["failures"] == [
        {"code": "solver_failure", "scenario": "Review", "message": "Review: solver failure: unavailable boundary"}
    ]
