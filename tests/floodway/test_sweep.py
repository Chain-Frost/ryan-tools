"""Tests for floodway interior discharge-sweep orchestration."""

from dataclasses import replace

import pytest
from culvert_solver import ConvergenceError, CrossingHydraulicResult, HydraulicResultStatus

import ryan_library.orchestrators.floodway.sweep as sweep_module
from ryan_library.classes.culvert import (
    CircularBarrelDefinition,
    CrossingDefinition,
    CulvertGroupDefinition,
    CulvertMaterialName,
    RoadwayCrestPointDefinition,
    RoadwayProfileDefinition,
    RoadwaySurfaceName,
    Scenario,
    ScenarioResult,
)
from ryan_library.classes.floodway import (
    FloodwayFormation,
    FloodwayFormationZone,
    FloodwayZone,
)
from ryan_library.orchestrators.floodway import (
    assess_floodway_discharge_sweep,
    find_roadway_overtopping_onset,
    find_roadway_submergence_onset,
)


def _crossing() -> CrossingDefinition:
    return CrossingDefinition(
        name="Sweep floodway",
        groups=(
            CulvertGroupDefinition(
                name="Relief pipe",
                barrel=CircularBarrelDefinition(
                    diameter_mm=600.0,
                    length=30.0,
                    inlet_invert=9.4,
                    outlet_invert=9.2,
                    roughness=0.013,
                    material=CulvertMaterialName.CONCRETE_PIPE,
                ),
            ),
        ),
        roadway=RoadwayProfileDefinition(
            points=(
                RoadwayCrestPointDefinition(station=0.0, elevation=10.30),
                RoadwayCrestPointDefinition(station=10.0, elevation=10.10),
                RoadwayCrestPointDefinition(station=20.0, elevation=10.25),
            ),
            discharge_coefficient=1.7,
            surface=RoadwaySurfaceName.PAVED,
        ),
    )


def _formation() -> FloodwayFormation:
    return FloodwayFormation(
        name="Sweep formation",
        crest_flow_length=9.0,
        zones=(
            FloodwayFormationZone(zone=FloodwayZone.PAVEMENT, slope=0.03, roughness=0.015),
            FloodwayFormationZone(zone=FloodwayZone.DOWNSTREAM_SHOULDER, elevation=10.0),
            FloodwayFormationZone(zone=FloodwayZone.DOWNSTREAM_BATTER, slope=1.0 / 3.0, roughness=0.04),
        ),
    )


def _scenario() -> Scenario:
    return Scenario(
        name="Maximum event",
        discharge=8.0,
        tailwater=9.5,
        aep_percent=2.0,
        source="Synthetic sweep regression",
    )


def test_automatic_lower_probe_is_supported_below_the_stage_gap() -> None:
    base = replace(_scenario(), discharge=0.43750756249999995)
    onset = find_roadway_overtopping_onset(_crossing(), base)
    assert onset is not None
    assert onset == pytest.approx(0.42778422, abs=1e-6)


def test_discharge_sweep_detects_overtopping_and_retains_non_aep_interior_states() -> None:
    crossing = _crossing()
    # End below the unsupported S2/M2 gap. The original 8 m³/s event
    # traverses an unresolved mixed-flow state, covered separately below.
    base = replace(_scenario(), discharge=0.43750756249999995)

    onset = find_roadway_overtopping_onset(crossing, base, minimum_discharge=0.4)
    assessments = assess_floodway_discharge_sweep(crossing, base, _formation(), points=5, minimum_discharge=0.4)

    assert onset is not None
    assert 0.4 < onset < base.discharge
    assert len(assessments) >= 5
    assert all(item.hydraulics.aep_percent is None for item in assessments)
    assert all("discharge sweep" in (item.hydraulics.source or "").lower() for item in assessments)
    assert any(item.hydraulics.roadway_discharge > 0.0 for item in assessments)


def test_discharge_sweep_honours_explicit_minimum_bound() -> None:
    assessments = assess_floodway_discharge_sweep(
        _crossing(),
        _scenario(),
        _formation(),
        points=4,
        minimum_discharge=6.0,
        maximum_discharge=8.0,
    )

    assert assessments
    for assessment in assessments:
        total_discharge = assessment.hydraulics.total_discharge
        assert total_discharge is not None
        assert 6.0 <= total_discharge <= 8.0


def test_submergence_search_scans_interior_when_upper_endpoint_is_free(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_overtopping_onset(
        _crossing: CrossingDefinition,
        _scenario: Scenario,
        *,
        maximum_discharge: float | None = None,
        discharge_tolerance: float = 1e-6,
        roadway_discharge_tolerance: float = 1e-9,
    ) -> float | None:
        del maximum_discharge, discharge_tolerance, roadway_discharge_tolerance
        return 1.0

    def fake_solve(_crossing: CrossingDefinition, scenario: Scenario) -> Scenario:
        return scenario

    def fake_submerged(scenario: Scenario) -> bool:
        return 2.0 <= scenario.discharge <= 4.0

    monkeypatch.setattr(sweep_module, "find_roadway_overtopping_onset", fake_overtopping_onset)
    monkeypatch.setattr(sweep_module, "_solve_sweep_state", fake_solve)
    monkeypatch.setattr(sweep_module, "_roadway_submerged", fake_submerged)

    onset = find_roadway_submergence_onset(
        _crossing(),
        replace(_scenario(), tailwater=10.2),
        maximum_discharge=8.0,
        discharge_tolerance=1e-6,
    )

    assert onset is not None
    assert abs(onset - 2.0) <= 1e-5


def test_fixed_tailwater_below_minimum_crest_needs_no_interior_scan(monkeypatch: pytest.MonkeyPatch) -> None:
    def active(*_args: object, **_kwargs: object) -> float:
        return 1.0

    monkeypatch.setattr(sweep_module, "find_roadway_overtopping_onset", active)

    def unexpected(*_args: object, **_kwargs: object) -> None:
        pytest.fail("Unnecessary submergence probe below the minimum crest")

    monkeypatch.setattr(sweep_module, "solve_crossing_scenario", unexpected)
    assert find_roadway_submergence_onset(_crossing(), _scenario()) is None


def test_unsupported_sweep_point_retains_solver_failure() -> None:
    with pytest.raises(ConvergenceError, match=r"Sweep floodway.*Maximum event.*Q=0\.45 m³/s") as failure:
        assess_floodway_discharge_sweep(
            _crossing(), _scenario(), _formation(), points=2, minimum_discharge=0.45, include_transition_searches=False
        )
    original = failure.value.__cause__
    assert isinstance(original, ConvergenceError)
    assert failure.value.bracket == original.bracket
    assert failure.value.iterations == original.iterations


def test_unresolved_status_cannot_define_onset_or_envelope(monkeypatch: pytest.MonkeyPatch) -> None:
    result = ScenarioResult(
        "Flow path",
        "Uncertain",
        CrossingHydraulicResult(
            headwater_elevation=10.25, total_discharge=0.45, tailwater_elevation=9.5, group_results=()
        ),
    )
    monkeypatch.setattr(CrossingHydraulicResult, "status", HydraulicResultStatus.UNRESOLVED)

    def unresolved(*_args: object) -> ScenarioResult:
        return result

    monkeypatch.setattr(sweep_module, "solve_crossing_scenario", unresolved)
    with pytest.raises(RuntimeError, match=r"Unresolved.*Uncertain"):
        find_roadway_overtopping_onset(_crossing(), _scenario())
    with pytest.raises(RuntimeError, match=r"Unresolved.*Uncertain"):
        sweep_module.assess_floodway_scenario(result, _formation())


def test_full_sweep_reports_unresolved_mixed_flow_instead_of_publishing_envelope() -> None:
    with pytest.raises(RuntimeError, match=r"Sweep floodway.*Maximum event.*mixed_flow_not_resolved"):
        assess_floodway_discharge_sweep(_crossing(), _scenario(), _formation(), points=5)


def test_explicit_range_does_not_probe_below_minimum(monkeypatch: pytest.MonkeyPatch) -> None:
    solve = sweep_module.solve_crossing_scenario
    probes: list[float] = []

    def record(crossing: CrossingDefinition, scenario: Scenario) -> ScenarioResult:
        probes.append(scenario.discharge)
        return solve(crossing, scenario)

    monkeypatch.setattr(sweep_module, "solve_crossing_scenario", record)
    assess_floodway_discharge_sweep(_crossing(), _scenario(), _formation(), points=2, minimum_discharge=6.0)
    assert min(probes) == 6.0
    assert max(probes) == 8.0
