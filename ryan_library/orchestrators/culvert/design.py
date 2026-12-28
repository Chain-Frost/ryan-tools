"""Evaluate and rank explicit culvert design candidates."""

from collections.abc import Sequence
from dataclasses import replace

from culvert_solver import ConvergenceError, InvalidInputError

from ...classes.culvert.candidate import DesignCandidate
from ...classes.culvert.criteria import DesignCriteria
from ...classes.culvert.results import (
    CandidateAssessment,
    DesignCriterionCheck,
    DesignFailure,
    DesignFailureCode,
    DesignRankingKey,
    DesignResult,
    ScenarioResult,
)
from ...classes.culvert.scenario import Scenario
from ...functions.culvert.adapter import build_solver_crossing
from ...functions.culvert.assessment import scenario_criterion_checks
from .solve import solve_crossing_scenario


def _rank_key(assessment: CandidateAssessment) -> DesignRankingKey:
    solver_crossing = build_solver_crossing(assessment.candidate.crossing)
    return DesignRankingKey(
        feasibility_priority=0 if assessment.passed else 1,
        total_full_area_m2=solver_crossing.total_full_area,
        total_barrels=solver_crossing.total_barrels,
        candidate_name=assessment.candidate.name,
    )


def design_crossing(
    candidates: Sequence[DesignCandidate],
    scenarios: Sequence[Scenario],
    criteria: DesignCriteria,
) -> DesignResult:
    """Test explicit candidates against all scenarios and rank feasible options by size."""
    if not candidates:
        msg = "candidates must contain at least one design candidate."
        raise ValueError(msg)
    if not scenarios:
        msg = "scenarios must contain at least one scenario."
        raise ValueError(msg)

    assessments: list[CandidateAssessment] = []
    for candidate in candidates:
        scenario_results: list[ScenarioResult] = []
        failure_reasons: list[str] = []
        failures: list[DesignFailure] = []
        criterion_checks: list[DesignCriterionCheck] = []
        for scenario in scenarios:
            try:
                result = solve_crossing_scenario(candidate.crossing, scenario)
            except (InvalidInputError, ConvergenceError) as exc:
                message = f"{scenario.name}: solver failure: {exc}"
                failure_reasons.append(message)
                failures.append(
                    DesignFailure(
                        code=DesignFailureCode.SOLVER_FAILURE,
                        scenario_name=scenario.name,
                        message=message,
                    )
                )
                continue
            scenario_results.append(result)
            checks = scenario_criterion_checks(result, candidate.crossing, criteria)
            criterion_checks.extend(checks)
            for check in checks:
                if (message := check.failure_reason) is None:
                    continue
                failure_reasons.append(message)
                failures.append(
                    DesignFailure(
                        code=DesignFailureCode.CRITERION,
                        scenario_name=scenario.name,
                        message=message,
                    )
                )
        assessments.append(
            CandidateAssessment(
                candidate=candidate,
                scenario_results=tuple(scenario_results),
                passed=not failure_reasons,
                failure_reasons=tuple(dict.fromkeys(failure_reasons)),
                failures=tuple(dict.fromkeys(failures)),
                criterion_checks=tuple(criterion_checks),
            )
        )

    ranked = [(_rank_key(assessment), assessment) for assessment in assessments]
    ranked.sort(key=lambda entry: entry[0])
    return DesignResult(assessments=tuple(replace(assessment, ranking_key=key) for key, assessment in ranked))
