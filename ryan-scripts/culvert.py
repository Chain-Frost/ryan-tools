r"""Run maintained culvert solve, analyse, design, rating and uncertainty workflows.

The versioned project file may be JSON or TOML and supports fixed-elevation and
Manning-channel tailwater definitions.

Minimal project example::

    {
      "schema_version": 1,
      "name": "Demo",
      "crossings": [{
        "name": "Crossing A",
        "groups": [{
          "name": "Pipes",
          "quantity": 2,
          "barrel": {
            "shape": "circular",
            "diameter_mm": 1200,
            "length_m": 40,
            "inlet_invert_elevation_m": 10.0,
            "outlet_invert_elevation_m": 9.5,
            "roughness_manning_n": 0.013,
            "material": "concrete_pipe"
          }
        }]
      }],
      "scenarios": [{
        "name": "Design",
        "discharge_m3s": 4.0,
        "tailwater": {"type": "fixed", "elevation_m": 10.0}
      }]
    }

Examples::

    python culvert.py analyse --project "D:\Project\culvert_project.json" --no-pause
    python culvert.py solve --project culvert_project.json --crossing "Crossing A" --scenario Design
    python culvert.py design --project culvert_project.json --diameters-mm 900 1200 1500 --quantities 1 2 3 \
        --max-headwater-elevation 11.5
    python culvert.py rating --project culvert_project.json --min-discharge 0.5 --max-discharge 8 --points 16
    python culvert.py uncertainty --project culvert_project.toml --study "Roughness sensitivity" --no-pause

Uncertainty writes complete JSON, evaluation CSV, metric-summary CSV and Markdown.
Completed studies return exit code 0 even when retained outcomes require engineering review;
exit code 1 indicates configuration, execution or export failure. Invalid CLI arguments use argparse exit code 2.
"""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from typing import TypeVar, cast

WRAPPER_VERSION = "2026-12-20.2"

WORKING_DIR: Path = Path(__file__).absolute().parent
DEFAULT_PROJECT_FILE = Path("culvert_project.json")
DEFAULT_OUTPUT_DIRECTORY = Path("culvert_results")
DEFAULT_RATING_POINTS = 11
DEFAULT_AUDIT_WORKBOOK = False
DEFAULT_REPORT_WORKFLOW = "scenario"
DEFAULT_UNCERTAINTY_STUDY: str | None = None
UNCERTAINTY_JSON_FILENAME = "uncertainty_results.json"
UNCERTAINTY_CSV_FILENAME = "uncertainty_results.csv"
UNCERTAINTY_SUMMARY_CSV_FILENAME = "uncertainty_summary.csv"
UNCERTAINTY_MARKDOWN_FILENAME = "uncertainty_results.md"
CONSOLE_LOG_LEVEL = "INFO"

import argparse
from collections.abc import Callable, Sequence

from culvert_solver import generate_discharge_range
from loguru import logger

from ryan_library.classes.culvert import (
    CircularBarrelDefinition,
    CrossingDefinition,
    CulvertProject,
    DesignCriteria,
    EventDefinition,
    RectangularBarrelDefinition,
    Scenario,
    ScenarioResult,
    UncertaintyStudy,
)
from ryan_library.functions.culvert.audit_workbook import export_run_audit_workbook, export_scenario_audit_workbook
from ryan_library.functions.culvert.candidate_generation import (
    generate_circular_candidates,
    generate_rectangular_candidates,
)
from ryan_library.functions.culvert.config import parse_project_bytes
from ryan_library.functions.culvert.event_import import parse_event_csv_bytes
from ryan_library.functions.culvert.export import (
    design_criteria_record,
    export_crossing_rating_csv,
    export_crossing_rating_json,
    export_design_result_json,
    export_scenario_results_csv,
    export_scenario_results_json,
)
from ryan_library.functions.culvert.run_manifest import (
    WORKFLOW_OUTPUTS,
    InputArtifact,
    capture_input,
    staged_run,
    verified_scenario_manifest,
    write_run_manifest,
    write_scenario_manifest,
)
from ryan_library.functions.culvert.uncertainty_export import (
    export_uncertainty_csv,
    export_uncertainty_json,
    export_uncertainty_summary_csv,
)
from ryan_library.functions.loguru_helpers import normalize_log_level, setup_logger
from ryan_library.functions.wrapper_utils import change_working_directory, pause_console, print_wrapper_banner
from ryan_library.orchestrators.culvert.analyse import analyse_project
from ryan_library.orchestrators.culvert.design import design_crossing
from ryan_library.orchestrators.culvert.events import materialize_event_scenarios
from ryan_library.orchestrators.culvert.rating import generate_crossing_rating
from ryan_library.orchestrators.culvert.report import (
    render_design_markdown,
    render_scenario_markdown,
    render_scenario_records_markdown,
)
from ryan_library.orchestrators.culvert.solve import solve_crossing_scenario
from ryan_library.orchestrators.culvert.uncertainty import run_uncertainty_study, select_uncertainty_targets
from ryan_library.orchestrators.culvert.uncertainty_report import render_uncertainty_markdown

_SELECT_NAMED_T = TypeVar("_SELECT_NAMED_T")


def _select_named(
    items: Sequence[_SELECT_NAMED_T], name: str | None, *, get_name: Callable[[_SELECT_NAMED_T], str]
) -> _SELECT_NAMED_T:
    if not items:
        msg = "No selectable items are available."
        raise ValueError(msg)
    if name is None:
        return items[0]
    for item in items:
        if get_name(item) == name:
            return item
    available = ", ".join(get_name(item) for item in items)
    msg = f"Unknown name {name!r}. Available: {available}"
    raise ValueError(msg)


def _output_path(base: Path, configured: Path | None) -> Path:
    output = configured or DEFAULT_OUTPUT_DIRECTORY
    return output.absolute() if output.is_absolute() else (base / output).absolute()


def _write_scenario_outputs(
    results: Sequence[ScenarioResult],
    output_directory: Path,
    project: CulvertProject,
    input_artifacts: Sequence[InputArtifact],
    execution: dict[str, object],
) -> None:
    output_directory.mkdir(parents=True, exist_ok=True)
    export_scenario_results_json(results, output_directory / "scenario_results.json")
    export_scenario_results_csv(results, output_directory / "scenario_results.csv")
    (output_directory / "scenario_results.md").write_text(render_scenario_markdown(results), encoding="utf-8")
    write_scenario_manifest(project, output_directory, input_artifacts=input_artifacts, execution=execution)


def _render_saved_report(output_directory: Path, *, audit_workbook: bool | None = None) -> None:
    source = output_directory / "scenario_results.json"
    raw = source.read_bytes()
    verified = verified_scenario_manifest(source, raw)
    payload = cast(object, json.loads(raw))
    if not isinstance(payload, list):
        msg = f"{source} must contain an array of scenario-result objects."
        raise ValueError(msg)
    records: list[dict[str, object]] = []
    for item in cast("list[object]", payload):
        if not isinstance(item, dict):
            msg = f"{source} must contain only scenario-result objects."
            raise ValueError(msg)
        records.append(cast("dict[str, object]", item))
    markdown = render_scenario_records_markdown(records)
    target = output_directory / "scenario_results.md"
    if DEFAULT_AUDIT_WORKBOOK if audit_workbook is None else audit_workbook:
        export_scenario_audit_workbook(source, output_directory / "scenario_audit.xlsx")
    # A sealed Markdown report is an input to verification, never a regeneration target.
    if verified is None:
        target.write_text(markdown, encoding="utf-8")
    print(markdown)


def _report_saved_workflow(resolved_output: Path, report_workflow: str | None, audit_workbook: bool | None) -> None:
    workflow = report_workflow or DEFAULT_REPORT_WORKFLOW
    if workflow == "scenario":
        _render_saved_report(resolved_output, audit_workbook=audit_workbook)
    else:
        if workflow not in WORKFLOW_OUTPUTS:
            msg = "Unsupported report workflow."
            raise ValueError(msg)
        if not (DEFAULT_AUDIT_WORKBOOK if audit_workbook is None else audit_workbook):
            msg = "Design, rating and uncertainty report modes require --audit-workbook."
            raise ValueError(msg)
        export_run_audit_workbook(
            resolved_output / WORKFLOW_OUTPUTS[workflow][0],
            resolved_output / f"{workflow}_audit.xlsx",
            workflow,
        )


def _run_design(
    *,
    crossing: CrossingDefinition,
    scenarios: Sequence[Scenario],
    output_directory: Path,
    diameters_mm: tuple[float, ...] | None,
    spans_mm: tuple[float, ...] | None,
    rises_mm: tuple[float, ...] | None,
    quantities: tuple[int, ...] | None,
    maximum_headwater_elevation: float | None,
    maximum_headwater_depth: float | None,
    maximum_outlet_velocity: float | None,
    maximum_roadway_discharge: float | None,
    configured_criteria: DesignCriteria | None,
) -> dict[str, object]:
    if maximum_headwater_elevation is None and configured_criteria is not None:
        maximum_headwater_elevation = configured_criteria.maximum_headwater_elevation
    if maximum_headwater_depth is None and configured_criteria is not None:
        maximum_headwater_depth = configured_criteria.maximum_headwater_depth
    if maximum_outlet_velocity is None and configured_criteria is not None:
        maximum_outlet_velocity = configured_criteria.maximum_outlet_velocity
    maximum_roadway_discharge = (
        maximum_roadway_discharge
        if maximum_roadway_discharge is not None
        else None
        if configured_criteria is None
        else configured_criteria.maximum_roadway_discharge
    )
    if configured_criteria is None and all(
        limit is None
        for limit in (
            maximum_headwater_elevation,
            maximum_headwater_depth,
            maximum_outlet_velocity,
            maximum_roadway_discharge,
        )
    ):
        msg = "design requires at least one explicit hydraulic design criterion."
        raise ValueError(msg)
    if len(crossing.groups) != 1:
        msg = "CLI candidate generation currently requires a single-group crossing."
        raise ValueError(msg)

    template_group = crossing.groups[0]
    design_quantities = quantities or (template_group.quantity,)
    template_barrel: object = template_group.barrel
    if isinstance(template_barrel, CircularBarrelDefinition):
        candidates = generate_circular_candidates(
            crossing,
            diameters_mm=diameters_mm or (template_barrel.diameter_mm,),
            quantities=design_quantities,
        )
    elif isinstance(template_barrel, RectangularBarrelDefinition):
        candidates = generate_rectangular_candidates(
            crossing,
            spans_mm=spans_mm or (template_barrel.span_mm,),
            rises_mm=rises_mm or (template_barrel.rise_mm,),
            quantities=design_quantities,
        )
    else:
        msg = "Unsupported barrel definition for candidate generation."
        raise TypeError(msg)

    criteria = DesignCriteria(
        maximum_headwater_elevation=maximum_headwater_elevation,
        maximum_headwater_depth=maximum_headwater_depth,
        maximum_headwater_ratio=(None if configured_criteria is None else configured_criteria.maximum_headwater_ratio),
        minimum_freeboard=None if configured_criteria is None else configured_criteria.minimum_freeboard,
        maximum_outlet_velocity=maximum_outlet_velocity,
        maximum_roadway_discharge=maximum_roadway_discharge,
        maximum_barrel_count=(None if configured_criteria is None else configured_criteria.maximum_barrel_count),
        maximum_total_structure_width=(
            None if configured_criteria is None else configured_criteria.maximum_total_structure_width
        ),
        require_resolved_result=(True if configured_criteria is None else configured_criteria.require_resolved_result),
    )
    result = design_crossing(candidates, scenarios, criteria)
    output_directory.mkdir(parents=True, exist_ok=True)
    export_design_result_json(result, output_directory / "design_results.json", criteria=criteria)
    markdown = render_design_markdown(result)
    (output_directory / "design_results.md").write_text(markdown, encoding="utf-8")
    print(markdown)
    return {
        "crossing": crossing.name,
        "criteria": design_criteria_record(criteria),
        "quantities": design_quantities,
        "diameters_mm": diameters_mm or (template_barrel.diameter_mm,)
        if isinstance(template_barrel, CircularBarrelDefinition)
        else None,
        "spans_mm": spans_mm or (template_barrel.span_mm,)
        if isinstance(template_barrel, RectangularBarrelDefinition)
        else None,
        "rises_mm": rises_mm or (template_barrel.rise_mm,)
        if isinstance(template_barrel, RectangularBarrelDefinition)
        else None,
    }


def _run_rating(
    *,
    crossing: CrossingDefinition,
    scenario: Scenario,
    output_directory: Path,
    minimum_discharge: float | None,
    maximum_discharge: float | None,
    points: int | None,
) -> dict[str, object]:
    q_max = maximum_discharge if maximum_discharge is not None else scenario.discharge
    q_min = minimum_discharge if minimum_discharge is not None else q_max / 10.0
    discharges = generate_discharge_range(q_min, q_max, points or DEFAULT_RATING_POINTS)
    result = generate_crossing_rating(crossing, discharges, scenario.tailwater)
    output_directory.mkdir(parents=True, exist_ok=True)
    rating_path = output_directory / "rating_curve.csv"
    export_crossing_rating_csv(result, rating_path)
    export_crossing_rating_json(result, output_directory / "rating_curve.json")
    print(f"Calculated {len(result.rating_curve.points)} rating points.")
    return {"crossing": crossing.name, "scenario": scenario.name, "discharges_m3s": list(discharges)}


def _run_uncertainty(
    project: CulvertProject,
    study_name: str | None,
    output_directory: Path,
    input_artifacts: Sequence[InputArtifact] = (),
) -> int:
    study: UncertaintyStudy = _select_named(
        project.uncertainty_studies, study_name or DEFAULT_UNCERTAINTY_STUDY, get_name=lambda item: item.name
    )
    result = run_uncertainty_study(project, study)
    export_uncertainty_json(result, output_directory / UNCERTAINTY_JSON_FILENAME)
    export_uncertainty_csv(result, output_directory / UNCERTAINTY_CSV_FILENAME)
    export_uncertainty_summary_csv(result, output_directory / UNCERTAINTY_SUMMARY_CSV_FILENAME)
    markdown = render_uncertainty_markdown(result)
    (output_directory / UNCERTAINTY_MARKDOWN_FILENAME).write_text(markdown, encoding="utf-8")
    write_run_manifest(
        project,
        output_directory,
        "uncertainty",
        (
            UNCERTAINTY_JSON_FILENAME,
            UNCERTAINTY_CSV_FILENAME,
            UNCERTAINTY_SUMMARY_CSV_FILENAME,
            UNCERTAINTY_MARKDOWN_FILENAME,
        ),
        input_artifacts=input_artifacts,
        execution={"study": study.name},
    )
    logger.success("Evaluated {} uncertainty evaluations.", len(result.evaluations))
    incomplete = sum(
        evaluation.failure is not None or evaluation.status not in study.aggregation_statuses
        for evaluation in result.evaluations
    )
    if incomplete:
        logger.warning("{} outcomes are excluded from statistics; review retained statuses and failures.", incomplete)
    return 0


def _uncertainty_event_reference_crossing(
    project: CulvertProject,
    study: UncertaintyStudy,
    events: Sequence[EventDefinition],
) -> CrossingDefinition:
    """Return the only valid geometry for inverse target-headwater event resolution."""
    if not any(event.target_headwater_elevation_m is not None for event in events):
        return project.crossings[0]
    targets = select_uncertainty_targets(project, study)
    if len(targets) != 1:
        msg = (
            "uncertainty --events-csv rows with target_headwater_elevation_m require the selected study "
            f"to resolve to exactly one crossing or alternative; {len(targets)} hydraulic targets are selected."
        )
        raise ValueError(msg)
    return targets[0][0]


def _run_uncertainty_command(
    project: CulvertProject,
    *,
    study_name: str | None,
    event_file: Path | None,
    input_artifacts: list[InputArtifact],
    working_directory: Path,
    output_directory: Path,
    crossing_name: str | None,
    scenario_name: str | None,
) -> int:
    if crossing_name is not None or scenario_name is not None:
        msg = "uncertainty selections belong in the study crossing_names/scenario_names fields."
        raise ValueError(msg)
    study: UncertaintyStudy = _select_named(
        project.uncertainty_studies,
        study_name or DEFAULT_UNCERTAINTY_STUDY,
        get_name=lambda item: item.name,
    )
    if event_file is not None:
        event_path = event_file if event_file.is_absolute() else working_directory / event_file
        event_raw, event_artifact = capture_input(event_path, "events")
        input_artifacts.append(event_artifact)
        events = parse_event_csv_bytes(event_raw)
        event_crossing = _uncertainty_event_reference_crossing(project, study, events)
        project = replace(
            project,
            scenarios=materialize_event_scenarios(
                events,
                event_crossing,
                default_tailwater=project.scenarios[0].tailwater,
            ),
        )
    return _run_uncertainty(project, study.name, output_directory, input_artifacts)


def main(
    *,
    command: str,
    working_directory: Path | None = None,
    project_file: Path | None = None,
    output_directory: Path | None = None,
    crossing_name: str | None = None,
    scenario_name: str | None = None,
    diameters_mm: tuple[float, ...] | None = None,
    spans_mm: tuple[float, ...] | None = None,
    rises_mm: tuple[float, ...] | None = None,
    quantities: tuple[int, ...] | None = None,
    maximum_headwater_elevation: float | None = None,
    maximum_headwater_depth: float | None = None,
    maximum_outlet_velocity: float | None = None,
    maximum_roadway_discharge: float | None = None,
    minimum_rating_discharge: float | None = None,
    maximum_rating_discharge: float | None = None,
    rating_points: int | None = None,
    console_log_level: str | None = None,
    event_file: Path | None = None,
    study_name: str | None = None,
    audit_workbook: bool | None = None,
    report_workflow: str | None = None,
) -> int:
    """Resolve wrapper settings and execute the requested shared culvert workflow."""
    print_wrapper_banner(wrapper_source="culvert.py", wrapper_file=Path(__file__), wrapper_version=WRAPPER_VERSION)
    target_directory = (working_directory or WORKING_DIR).absolute()
    configured_project = project_file or DEFAULT_PROJECT_FILE
    project_path = (
        configured_project.absolute()
        if configured_project.is_absolute()
        else (target_directory / configured_project).absolute()
    )
    resolved_output = _output_path(target_directory, output_directory)
    if not change_working_directory(target_dir=target_directory):
        return 1

    with setup_logger(console_log_level=console_log_level or CONSOLE_LOG_LEVEL):
        try:
            if command == "report":
                _report_saved_workflow(resolved_output, report_workflow, audit_workbook)
                logger.success("Culvert report completed; outputs: {}", resolved_output)
                return 0
            raw, artifact = capture_input(project_path, "project")
            project = parse_project_bytes(raw, project_path.suffix)
            input_artifacts = [artifact]
            if command == "uncertainty":
                with staged_run(resolved_output, "uncertainty") as run_output:
                    result = _run_uncertainty_command(
                        project,
                        study_name=study_name,
                        event_file=event_file,
                        input_artifacts=input_artifacts,
                        working_directory=target_directory,
                        output_directory=run_output,
                        crossing_name=crossing_name,
                        scenario_name=scenario_name,
                    )
                logger.success("Culvert workflow completed; outputs: {}", resolved_output)
                return result

            crossing: CrossingDefinition = _select_named(
                project.crossings,
                crossing_name,
                get_name=lambda item: item.name,
            )
            if event_file is not None:
                event_path = event_file if event_file.is_absolute() else target_directory / event_file
                event_raw, event_artifact = capture_input(event_path, "events")
                input_artifacts.append(event_artifact)
                events = parse_event_csv_bytes(event_raw)
                project = replace(
                    project,
                    scenarios=materialize_event_scenarios(
                        events,
                        crossing,
                        default_tailwater=project.scenarios[0].tailwater,
                    ),
                )
            scenario: Scenario = _select_named(
                project.scenarios,
                scenario_name,
                get_name=lambda item: item.name,
            )

            workflow = {"solve": "scenario", "analyse": "scenario", "compare": "scenario"}.get(command, command)
            with staged_run(resolved_output, workflow) as run_output:
                if command == "solve":
                    results = (solve_crossing_scenario(crossing, scenario),)
                    _write_scenario_outputs(
                        results,
                        run_output,
                        project,
                        input_artifacts,
                        {"command": command, "crossing": crossing.name, "scenario": scenario.name},
                    )
                    print(render_scenario_markdown(results))
                elif command in {"analyse", "compare"}:
                    results = analyse_project(project)
                    _write_scenario_outputs(
                        results,
                        run_output,
                        project,
                        input_artifacts,
                        {
                            "command": command,
                            "event_reference_crossing": crossing.name if event_file is not None else None,
                        },
                    )
                    print(render_scenario_markdown(results))
                elif command == "design":
                    execution = _run_design(
                        crossing=crossing,
                        scenarios=project.scenarios,
                        output_directory=run_output,
                        diameters_mm=diameters_mm,
                        spans_mm=spans_mm,
                        rises_mm=rises_mm,
                        quantities=quantities,
                        maximum_headwater_elevation=maximum_headwater_elevation,
                        maximum_headwater_depth=maximum_headwater_depth,
                        maximum_outlet_velocity=maximum_outlet_velocity,
                        maximum_roadway_discharge=maximum_roadway_discharge,
                        configured_criteria=project.design_criteria,
                    )
                    write_run_manifest(
                        project,
                        run_output,
                        "design",
                        ("design_results.json", "design_results.md"),
                        input_artifacts=input_artifacts,
                        execution=execution,
                    )
                elif command == "rating":
                    execution = _run_rating(
                        crossing=crossing,
                        scenario=scenario,
                        output_directory=run_output,
                        minimum_discharge=minimum_rating_discharge,
                        maximum_discharge=maximum_rating_discharge,
                        points=rating_points,
                    )
                    write_run_manifest(
                        project,
                        run_output,
                        "rating",
                        ("rating_curve.csv", "rating_curve.json"),
                        input_artifacts=input_artifacts,
                        execution=execution,
                    )
                else:
                    msg = f"Unsupported command: {command}"
                    raise ValueError(msg)
            logger.success("Culvert workflow completed; outputs: {}", resolved_output)
        except (OSError, ValueError, RuntimeError):
            logger.exception("Culvert workflow failed.")
            return 1
    return 0


def _parse_cli_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run culvert solve, analysis, design, rating or uncertainty workflows using ryan-culverts hydraulics.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("command", choices=("solve", "analyse", "compare", "design", "rating", "report", "uncertainty"))
    parser.add_argument(
        "--audit-workbook",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="In report mode, also export a non-overwriting Excel audit workbook.",
    )
    parser.add_argument(
        "--report-workflow",
        choices=tuple(WORKFLOW_OUTPUTS),
        help="Saved run to report; default: scenario. Other workflows require --audit-workbook.",
    )
    parser.add_argument("--study", help="Named uncertainty study; default: editable setting or first configured study.")
    parser.add_argument("--project", type=Path, help="Versioned project JSON or TOML; default: culvert_project.json.")
    parser.add_argument("--directory", type=Path, help="Working directory; default: wrapper directory.")
    parser.add_argument("--output-directory", type=Path, help="Output directory; default: culvert_results.")
    parser.add_argument("--crossing", help="Named crossing; default: first project crossing.")
    parser.add_argument("--scenario", help="Named scenario; default: first project scenario.")
    parser.add_argument(
        "--events-csv",
        type=Path,
        help="Replace project scenarios with imported flow/headwater targets; no hydrology is performed.",
    )
    parser.add_argument("--diameters-mm", type=float, nargs="+")
    parser.add_argument("--spans-mm", type=float, nargs="+")
    parser.add_argument("--rises-mm", type=float, nargs="+")
    parser.add_argument("--quantities", type=int, nargs="+")
    parser.add_argument("--max-headwater-elevation", type=float)
    parser.add_argument("--max-headwater-depth", type=float)
    parser.add_argument("--max-outlet-velocity", type=float)
    parser.add_argument("--max-roadway-discharge", type=float)
    parser.add_argument("--min-discharge", type=float)
    parser.add_argument("--max-discharge", type=float)
    parser.add_argument("--points", type=int)
    parser.add_argument("--console-log-level", type=normalize_log_level)
    parser.add_argument("--no-pause", action="store_true")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_cli_arguments()
    result = main(
        command=args.command,
        working_directory=args.directory,
        project_file=args.project,
        output_directory=args.output_directory,
        crossing_name=args.crossing,
        scenario_name=args.scenario,
        diameters_mm=None if args.diameters_mm is None else tuple(args.diameters_mm),
        spans_mm=None if args.spans_mm is None else tuple(args.spans_mm),
        rises_mm=None if args.rises_mm is None else tuple(args.rises_mm),
        quantities=None if args.quantities is None else tuple(args.quantities),
        maximum_headwater_elevation=args.max_headwater_elevation,
        maximum_headwater_depth=args.max_headwater_depth,
        maximum_outlet_velocity=args.max_outlet_velocity,
        maximum_roadway_discharge=args.max_roadway_discharge,
        minimum_rating_discharge=args.min_discharge,
        maximum_rating_discharge=args.max_discharge,
        rating_points=args.points,
        console_log_level=args.console_log_level,
        event_file=args.events_csv,
        study_name=args.study,
        audit_workbook=args.audit_workbook,
        report_workflow=args.report_workflow,
    )
    print_wrapper_banner(
        wrapper_source="culvert.py",
        wrapper_file=Path(__file__),
        wrapper_version=WRAPPER_VERSION,
        leading_blank_line=True,
    )
    if not args.no_pause:
        pause_console()
    raise SystemExit(result)
