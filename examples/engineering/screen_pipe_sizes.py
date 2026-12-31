"""Screen synthetic pipe sizes using a design discharge from an English-unit HY-8 input.

The supplied flow is an authored value, not a parsed report field. All elevations
share a local datum. This example neither launches HY-8 nor validates its results.
"""

from run_hy8 import FlowDefinition, UnitSystem, field_units
from ryan_core.units import convert_value
from ryan_crossings.classes.culvert import (
    CircularBarrelDefinition,
    CrossingDefinition,
    CulvertGroupDefinition,
    DesignCandidate,
    DesignCriteria,
    DesignResult,
    Scenario,
)

from ryan_library.orchestrators.culvert import design_crossing


def _candidate(diameter_mm: int) -> DesignCandidate:
    name = f"{diameter_mm} mm"
    barrel = CircularBarrelDefinition(
        diameter_mm=diameter_mm, length=40, inlet_invert=10.0, outlet_invert=9.5, roughness=0.013
    )
    return DesignCandidate(name, CrossingDefinition(name, (CulvertGroupDefinition("Pipe", barrel),)))


def screen_sizes() -> DesignResult:
    """Rank two pipes for a 35 ft³/s input and a maximum headwater elevation of 11 m."""
    units = field_units(FlowDefinition, project_units=UnitSystem.ENGLISH)
    flow = convert_value(35, units["design"], "m3/s")
    return design_crossing(
        candidates=(_candidate(600), _candidate(1200)),
        scenarios=(Scenario("Design", discharge=flow, tailwater=9.9),),
        criteria=DesignCriteria(maximum_headwater_elevation=11.0),
    )


if __name__ == "__main__":
    for option in screen_sizes().assessments:
        print(option.candidate.name, option.passed, option.failure_reasons)
        for result in option.scenario_results:
            print(result.hydraulic_result.headwater_elevation, "m", result.warning_codes, result.applicability_codes)
