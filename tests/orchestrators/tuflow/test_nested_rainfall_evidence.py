"""Exercise the generated controls through PyTUFLOW without running the solver."""

from pathlib import Path

import pytest
from ryan_hydrology.functions.hydrology.nested_storm_tuflow import RainKind, write_column_bundle, write_tuflow_bundle
from ryan_hydrology.functions.hydrology.nested_storms import DepthAnchor, EventLosses, RainfallCurve, generate_storm
from ryan_hydrology.functions.hydrology.rainfall_loss_screening import LossSpec

from ryan_library.functions.tuflow.command_plan import CommandPlan, PlannedRun
from ryan_library.orchestrators.tuflow.rainfall_input_audit import audit_command_plan


@pytest.mark.parametrize("command", ["BC Event File", "Event File"])
@pytest.mark.parametrize("combined", [True, False])
@pytest.mark.parametrize("kind", ["gross", "excess"])
def test_generated_rainfall_evidence(tmp_path: Path, combined: bool, kind: RainKind, command: str) -> None:
    folder = tmp_path / "inputs"
    storms = {
        event: generate_storm(
            RainfallCurve(
                "1%", "synthetic", (DepthAnchor(5, 4, 0.8, factor), DepthAnchor(10, 6, 0.8, factor)), scenario
            ),
            10,
            timestep_min=5,
            loading="FL",
            losses=EventLosses(LossSpec(1, continuing_loss_mm_per_hour=2)),
        )
        for event, factor, scenario in (("BASE", 1.0, "baseline"), ("FUTURE", 1.25, "2050_SSP2"))
    }
    if combined:
        write_column_bundle(folder, {"RF": storms}, kind=kind)
    else:
        write_tuflow_bundle(folder, storms, boundary_name="RF", kind=kind)
    tcf = folder / "model.tcf"
    tcf.write_text(
        f"{command} == Event_File.tef\nBC Database == bc_dbase.csv\nBC Control File == model.tbc\n", encoding="utf-8"
    )
    (folder / "model.tbc").write_text("Global Rainfall BC == RF\n", encoding="utf-8")
    plan = _future_plan(tcf)
    run = plan.runs[0]
    original = audit_command_plan(plan)
    boundary = original.runs[0].rainfall[0]
    assert boundary.column == ("FUTURE" if combined else "Rainfall")
    assert "rainfall_generation" not in original.to_dict()
    expected = folder / ("RF.csv" if combined else "rf_inflow/rain_FUTURE.csv")
    assert tuple(map(Path, boundary.resolved_sources)) == (expected,)
    manifests = (folder / "manifest.json",)
    audited = audit_command_plan(plan, rainfall_manifests=manifests)
    assert audited.runs == original.runs
    evidence = audited.rainfall_generation
    assert evidence is not None
    assert not evidence.manifest_diagnostics
    (link,) = evidence.links
    assert link.status == "verified", link.detail
    assert link.event is not None
    event_record = evidence.events[link.event]
    assert link.event_token == run.flag_pairs[0][1]
    assert event_record["scenario"] == "2050_SSP2"
    assert event_record["rainfall_kind"] == kind
    assert event_record["losses_applied"] is (kind == "excess")
    assert event_record["exported_total_mm"] == pytest.approx(boundary.bc_adjusted_sum_mm)
    rain = Path(boundary.resolved_sources[0])
    rain.write_bytes(rain.read_bytes() + b"\n")
    changed = audit_command_plan(plan, rainfall_manifests=manifests)
    assert changed.rainfall_generation is not None
    (stale,) = changed.rainfall_generation.links
    assert stale.status == "rejected"
    assert "SHA-256" in str(stale.detail)
    assert changed.runs[0].rainfall == original.runs[0].rainfall


def _future_plan(tcf: Path) -> CommandPlan:
    folder = tcf.parent
    source = folder / "runs.txt"
    run = PlannedRun(
        index=1,
        source=source,
        line_start=1,
        line_end=1,
        tcf=tcf,
        working_directory=folder,
        flag_pairs=(("e1", "FUTURE"),),
        arguments=("-e1", "FUTURE"),
        executable=None,
    )
    return CommandPlan(source=source, runs=(run,), directories=(), ignored_statements=0, syntax="commands")


@pytest.mark.parametrize("command", ["BC Event File", "Event File"])
def test_missing_event_file_is_unresolved(tmp_path: Path, command: str) -> None:
    tcf = tmp_path / "model.tcf"
    tcf.write_text(f"{command} == missing.tef\n", encoding="utf-8")
    (run,) = audit_command_plan(_future_plan(tcf)).runs
    assert not run.rainfall
    assert any(
        finding.code == "MODEL_CONTEXT_UNRESOLVED" and "missing.tef" in finding.detail for finding in run.findings
    )


def test_unselected_scenario_cannot_supply_the_only_matching_event_file(tmp_path: Path) -> None:
    (tmp_path / "events_other.tef").write_text(
        "Define Event == FUTURE\n    BC Event Source == ~NSTORM~ | OTHER\nEnd Define\n", encoding="utf-8"
    )
    tcf = tmp_path / "model.tcf"
    (tmp_path / "rain.csv").write_text("Time,OTHER\n0,0\n1,2\n", encoding="utf-8")
    (tmp_path / "bc.csv").write_text("Name,Source,Column 1,Column 2\nRF,rain.csv,Time,~NSTORM~\n", encoding="utf-8")
    (tmp_path / "model.tbc").write_text("Global Rainfall BC == RF\n", encoding="utf-8")
    tcf.write_text(
        "BC Event File == events_<<~s1~>>.tef\nBC Database == bc.csv\nBC Control File == model.tbc\n", encoding="utf-8"
    )
    (run,) = audit_command_plan(_future_plan(tcf)).runs
    assert all(boundary.bc_adjusted_sum_mm is None for boundary in run.rainfall), run
    assert any(finding.code in {"MODEL_CONTEXT_UNRESOLVED", "RF_SERIES_UNRESOLVED"} for finding in run.findings)
