"""Reusable helpers for culvert project workflows."""

from importlib import import_module
from typing import TYPE_CHECKING

from .adapter import build_solver_barrel, build_solver_crossing, build_solver_group, build_solver_roadway
from .assessment import assess_scenario
from .candidate_generation import generate_circular_candidates, generate_rectangular_candidates
from .config import (
    SCHEMA_VERSION,
    export_project_json,
    load_project,
    load_project_json,
    project_record,
    uncertainty_study_record,
)
from .event_import import load_event_csv
from .export import (
    candidate_assessment_record,
    crossing_definition_record,
    design_criteria_record,
    export_crossing_rating_csv,
    export_crossing_rating_json,
    export_design_result_json,
    export_scenario_results_csv,
    export_scenario_results_json,
    scenario_result_record,
)
from .tuflow_configuration import (
    CircularCulvertConfiguration,
    CircularInletConfiguration,
    CulvertShapeName,
    TuflowLossParameters,
    parse_circular_inlet_configuration,
    parse_tuflow_shape,
)
from .uncertainty import generate_study_samples
from .uncertainty_evaluation import evaluate_crossing_sample, sampled_crossing_inputs
from .uncertainty_export import (
    export_uncertainty_csv,
    export_uncertainty_json,
    export_uncertainty_summary_csv,
    study_evaluation_record,
    study_summary_record,
    uncertainty_result_record,
)
from .uncertainty_statistics import aggregate_study_evaluations

if TYPE_CHECKING:
    from . import plotting as plotting
    from . import tuflow_attributes as tuflow_attributes
    from . import tuflow_engines as tuflow_engines
    from .plotting import plot_longitudinal_profile, plot_rating_curve, save_figure
    from .tuflow_attributes import (
        TuflowCulvertAttributes,
        inlet_from_mapping,
        load_tuflow_culvert_attributes,
        losses_from_mapping,
        material_from_mapping,
        parse_culvert_material,
        resolve_circular_configuration,
        resolve_tuflow_losses,
    )
    from .tuflow_engines import (
        CulvertEngine,
        CulvertEngineResult,
        TuflowCircularCulvert,
        solve_tuflow_culvert_forward,
        solve_tuflow_culvert_inverse,
    )

# Keep these package-level exports available without importing workflow adapters
# when callers use the numerical assessment APIs.
_LAZY_EXPORTS = {
    "plot_longitudinal_profile": ".plotting",
    "plot_rating_curve": ".plotting",
    "save_figure": ".plotting",
    "TuflowCulvertAttributes": ".tuflow_attributes",
    "inlet_from_mapping": ".tuflow_attributes",
    "load_tuflow_culvert_attributes": ".tuflow_attributes",
    "losses_from_mapping": ".tuflow_attributes",
    "material_from_mapping": ".tuflow_attributes",
    "parse_culvert_material": ".tuflow_attributes",
    "resolve_circular_configuration": ".tuflow_attributes",
    "resolve_tuflow_losses": ".tuflow_attributes",
    "CulvertEngine": ".tuflow_engines",
    "CulvertEngineResult": ".tuflow_engines",
    "TuflowCircularCulvert": ".tuflow_engines",
    "solve_tuflow_culvert_forward": ".tuflow_engines",
    "solve_tuflow_culvert_inverse": ".tuflow_engines",
}
_LAZY_SUBMODULES = {"plotting", "tuflow_attributes", "tuflow_engines"}

__all__: list[str] = [
    "SCHEMA_VERSION",
    "CircularCulvertConfiguration",
    "CircularInletConfiguration",
    "CulvertEngine",
    "CulvertEngineResult",
    "CulvertShapeName",
    "TuflowCircularCulvert",
    "TuflowCulvertAttributes",
    "TuflowLossParameters",
    "aggregate_study_evaluations",
    "assess_scenario",
    "build_solver_barrel",
    "build_solver_crossing",
    "build_solver_group",
    "build_solver_roadway",
    "candidate_assessment_record",
    "crossing_definition_record",
    "design_criteria_record",
    "evaluate_crossing_sample",
    "export_crossing_rating_csv",
    "export_crossing_rating_json",
    "export_design_result_json",
    "export_project_json",
    "export_scenario_results_csv",
    "export_scenario_results_json",
    "export_uncertainty_csv",
    "export_uncertainty_json",
    "export_uncertainty_summary_csv",
    "generate_circular_candidates",
    "generate_rectangular_candidates",
    "generate_study_samples",
    "inlet_from_mapping",
    "load_event_csv",
    "load_project",
    "load_project_json",
    "load_tuflow_culvert_attributes",
    "losses_from_mapping",
    "material_from_mapping",
    "parse_circular_inlet_configuration",
    "parse_culvert_material",
    "parse_tuflow_shape",
    "plot_longitudinal_profile",
    "plot_rating_curve",
    "project_record",
    "resolve_circular_configuration",
    "resolve_tuflow_losses",
    "sampled_crossing_inputs",
    "save_figure",
    "scenario_result_record",
    "solve_tuflow_culvert_forward",
    "solve_tuflow_culvert_inverse",
    "study_evaluation_record",
    "study_summary_record",
    "uncertainty_result_record",
    "uncertainty_study_record",
]


def __getattr__(name: str) -> object:
    """Resolve a plotting or TUFLOW integration export on first access."""
    if name in _LAZY_SUBMODULES:
        return import_module(f".{name}", __name__)
    if name in _LAZY_EXPORTS:
        module = import_module(_LAZY_EXPORTS[name], __name__)
        obj = getattr(module, name)
        globals()[name] = obj
        return obj
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


def __dir__() -> list[str]:
    """Include lazy exports in package discovery."""
    return sorted(set(globals()).union(__all__, _LAZY_SUBMODULES))
