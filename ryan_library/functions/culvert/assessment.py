"""Assess hydraulic results against explicit design criteria."""

from culvert_solver import HydraulicResultStatus

from ...classes.culvert.criteria import DesignCriteria
from ...classes.culvert.crossing import CircularBarrelDefinition, CrossingDefinition
from ...classes.culvert.results import DesignCriterionCheck, ScenarioResult


def _maximum_check(
    scenario_name: str,
    criterion: str,
    value: float | int,
    threshold: float | int | None,
    description: str,
    units: str | None = None,
) -> DesignCriterionCheck | None:
    if threshold is None:
        return None
    failure = None
    if value > threshold:
        value_text, threshold_text = (
            (str(value), str(threshold)) if isinstance(threshold, int) else (f"{value:.3f}", f"{threshold:.3f}")
        )
        suffix = f" {units}" if units else ""
        failure = f"{scenario_name}: {description} {value_text}{suffix} exceeds {threshold_text}{suffix}"
    return DesignCriterionCheck(scenario_name, criterion, value, threshold, "<=", units, failure)


def _freeboard_check(
    result: ScenarioResult,
    crossing: CrossingDefinition,
    minimum_freeboard: float | None,
) -> DesignCriterionCheck | None:
    if minimum_freeboard is None:
        return None
    scenario = result.scenario_name
    if crossing.roadway is None:
        freeboard = None
        failure = f"{scenario}: minimum freeboard criterion requires a roadway crest"
    else:
        freeboard = crossing.roadway.crest_elevation - result.hydraulic_result.headwater_elevation
        failure = (
            None
            if freeboard >= minimum_freeboard
            else f"{scenario}: freeboard {freeboard:.3f} m is less than {minimum_freeboard:.3f} m"
        )
    return DesignCriterionCheck(scenario, "minimum_freeboard", freeboard, minimum_freeboard, ">=", "m", failure)


def _resolved_check(result: ScenarioResult, required: bool) -> DesignCriterionCheck | None:
    if not required:
        return None
    scenario = result.scenario_name
    status = result.hydraulic_result.status
    return DesignCriterionCheck(
        scenario,
        "require_resolved_result",
        status.value,
        HydraulicResultStatus.UNRESOLVED.value,
        "!=",
        failure_reason=f"{scenario}: hydraulic result is unresolved"
        if status is HydraulicResultStatus.UNRESOLVED
        else None,
    )


def scenario_criterion_checks(
    result: ScenarioResult,
    crossing: CrossingDefinition,
    criteria: DesignCriteria,
) -> tuple[DesignCriterionCheck, ...]:
    """Evaluate the active criteria and retain their actual comparison inputs."""
    hydraulic = result.hydraulic_result
    scenario = result.scenario_name
    minimum_inlet = min(group.barrel.inlet_invert for group in crossing.groups)
    headwater_depth = hydraulic.headwater_elevation - minimum_inlet
    headwater_ratio = max(
        (
            (hydraulic.headwater_elevation - group.barrel.inlet_invert)
            / (
                group.barrel.diameter_mm / 1000.0
                if isinstance(group.barrel, CircularBarrelDefinition)
                else group.barrel.rise_mm / 1000.0
            )
            for group in crossing.groups
        ),
        default=0.0,
    )
    barrel_count = sum(group.quantity for group in crossing.groups)
    structure_width = sum(
        group.quantity
        * (group.barrel.diameter_mm if isinstance(group.barrel, CircularBarrelDefinition) else group.barrel.span_mm)
        / 1000.0
        for group in crossing.groups
    )
    checks = (
        _maximum_check(scenario, "maximum_barrel_count", barrel_count, criteria.maximum_barrel_count, "barrel count"),
        _maximum_check(
            scenario,
            "maximum_total_structure_width",
            structure_width,
            criteria.maximum_total_structure_width,
            "nominal structure width",
            "m",
        ),
        _resolved_check(result, criteria.require_resolved_result),
        _maximum_check(
            scenario,
            "maximum_headwater_elevation",
            hydraulic.headwater_elevation,
            criteria.maximum_headwater_elevation,
            "headwater elevation",
            "m",
        ),
        _maximum_check(
            scenario,
            "maximum_headwater_depth",
            headwater_depth,
            criteria.maximum_headwater_depth,
            "headwater depth",
            "m",
        ),
        _maximum_check(scenario, "maximum_headwater_ratio", headwater_ratio, criteria.maximum_headwater_ratio, "HW/D"),
        _freeboard_check(result, crossing, criteria.minimum_freeboard),
        _maximum_check(
            scenario,
            "maximum_outlet_velocity",
            result.maximum_outlet_velocity,
            criteria.maximum_outlet_velocity,
            "outlet velocity",
            "m/s",
        )
        if criteria.maximum_outlet_velocity is not None
        else None,
        _maximum_check(
            scenario,
            "maximum_roadway_discharge",
            hydraulic.roadway_discharge,
            criteria.maximum_roadway_discharge,
            "roadway discharge",
            "m3/s",
        ),
    )
    return tuple(check for check in checks if check is not None)


def assess_scenario(
    result: ScenarioResult,
    crossing: CrossingDefinition,
    criteria: DesignCriteria,
) -> tuple[str, ...]:
    """Return governing failure reasons for one scenario, or an empty tuple when it passes."""
    return tuple(
        check.failure_reason
        for check in scenario_criterion_checks(result, crossing, criteria)
        if check.failure_reason is not None
    )
