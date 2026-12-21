"""MCP catalogue contracts independent of proprietary applications.

These tests verify discovery and safety metadata; they do not execute engineering tools
or establish installed-wheel/external-application readiness.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from ryan_library.mcp import registry as registry_module
from ryan_library.mcp.installed_scripts import installed_files
from ryan_library.mcp.models import CapabilityProfile, ExecutionTarget
from ryan_library.mcp.registry import WorkflowRegistry


def _all_catalogue_scripts() -> dict[str, str]:
    registry = WorkflowRegistry(configured_profile=CapabilityProfile.PRIVILEGED, discover_repository=False)
    listing = registry.list_workflows(include_unavailable=True)
    return {item["id"]: item["execution_target"] for item in listing["workflows"] if item["execution_kind"] == "script"}


def test_all_curated_script_targets_are_in_the_wheel_selection() -> None:
    targets = _all_catalogue_scripts()
    selected = {f"ryan-scripts/{path}" for path in installed_files()}

    # 37 workflow records share 34 script files across two HY-8/native pairs and the TUFLOW preview/run pair.
    assert len(targets) == 37
    assert len(set(targets.values())) == 34
    assert targets["tuflow_raster_direct_maximum"] == (
        "ryan-scripts/TUFLOW-python/raster_processing/run_asc_to_asc_maximum_searches.py"
    )
    assert set(targets.values()) <= selected
    assert all(value.startswith("ryan-scripts/") for value in targets.values())


@pytest.mark.parametrize(
    "bad_path",
    [
        "../outside.py",
        "ryan-scripts/../outside.py",
        "ryan-scripts/../../outside.py",
        "/tmp/ryan-scripts/test.py",
        "C:/ryan-scripts/test.py",
        r"C:\\ryan-scripts\\test.py",
        r"ryan-scripts\\..\\outside.py",
        "ryan-scripts/a//b.py",
        "ryan-scripts/./test.py",
        "ryan-scripts/",
    ],
)
def test_unsafe_script_targets_are_rejected_on_every_platform(bad_path: str) -> None:
    with pytest.raises(ValueError, match="relative ryan-scripts path"):
        ExecutionTarget.from_mapping({"script": bad_path})


def test_legitimate_nested_script_target_remains_supported() -> None:
    target = ExecutionTarget.from_mapping({"script": "ryan-scripts/TUFLOW-python/log_processing/report.py"})
    assert target.value == "ryan-scripts/TUFLOW-python/log_processing/report.py"


def test_synthetic_installed_wheel_layout_discovers_all_targets_without_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # This emulates the sibling site-packages layout, not a true pip-installed wheel.
    # The CI wheel smoke and the Windows acceptance checklist cover that separate gate.
    scripts_root = tmp_path / "site packages - 測試" / "ryan-scripts"
    for target in set(_all_catalogue_scripts().values()):
        path = scripts_root / Path(target).relative_to("ryan-scripts")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('WRAPPER_VERSION = "2026-12-20.3"\n', encoding="utf-8")

    monkeypatch.setattr(registry_module, "installed_scripts_directory", lambda: scripts_root)
    registry = WorkflowRegistry(configured_profile=CapabilityProfile.PRIVILEGED, discover_repository=False)
    listing = registry.list_workflows(include_unavailable=True)

    assert registry.repository_root is None
    assert listing["workflow_count"] == 37
    assert all(item["available"] for item in listing["workflows"])
    for workflow in listing["workflows"]:
        details = registry.get_workflow(workflow["id"])
        assert details["script_source"] == "installed_distribution"
        assert details["availability_scope"] == "entry_point_only"
        assert details["command_prefix"][0] == sys.executable
        assert str(scripts_root) in details["command_prefix"][1]
        assert details["wrapper_version"] == "2026-12-20.3"
        assert details["external_prerequisites"]["status"] != "verified"


def test_external_execution_never_implies_validated_application() -> None:
    registry = WorkflowRegistry(configured_profile=CapabilityProfile.PRIVILEGED, discover_repository=False)
    listing = registry.list_workflows(include_unavailable=True)
    external_ids = {item["id"] for item in listing["workflows"] if item["mutation"] == "executes_external"}

    assert {
        "tuflow_culvert_evaluate_maximums_hy8",
        "tuflow_culvert_evaluate_1d_nwk_hy8",
        "run_tuflow_batch",
        "batch_vector_clip",
    } <= external_ids
    for workflow_id in external_ids:
        details = registry.get_workflow(workflow_id)
        assert details["profile"] == "privileged"
        assert details["requires_explicit_approval"] is True
        assert details["external_prerequisites"]["status"] in {"not_verified", "not_declared"}
        assert details["availability_scope"] == "entry_point_only"


def test_replace_and_delete_workflows_require_privileged_approval() -> None:
    registry = WorkflowRegistry(configured_profile=CapabilityProfile.PRIVILEGED, discover_repository=False)
    ids = {
        "audit_and_recompress_geotiffs",
        "tuflow_log_summary_append_master",
        "delete_duplicate_tuflow_files",
        "remove_excel_protection",
    }
    for workflow_id in ids:
        details = registry.get_workflow(workflow_id)
        assert details["profile"] == "privileged"
        assert details["requires_explicit_approval"] is True
    assert registry.get_workflow("audit_and_recompress_geotiffs")["mutation"] == "in_place"
    clipping = registry.get_workflow("batch_vector_clip")
    assert clipping["mutation"] == "executes_external"
    assert clipping["external_prerequisites"]["status"] == "not_verified"
    assert clipping["external_prerequisites"]["declared_program"] == "ogr2ogr"


def test_default_profile_hides_all_in_place_deleting_and_external_workflows() -> None:
    registry = WorkflowRegistry(configured_profile=CapabilityProfile.CREATE, discover_repository=False)
    listing = registry.list_workflows(include_unavailable=True)
    assert all(item["mutation"] not in {"in_place", "deletes", "executes_external"} for item in listing["workflows"])


def test_unsafe_legacy_entrypoints_never_advertise_a_help_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "site-packages" / "ryan-scripts"
    targets = _all_catalogue_scripts()
    for workflow_id in ("run_tuflow_batch", "delete_duplicate_tuflow_files"):
        wrapper = root / Path(targets[workflow_id]).relative_to("ryan-scripts")
        wrapper.parent.mkdir(parents=True, exist_ok=True)
        wrapper.write_text("# synthetic and never run\\n", encoding="utf-8")

    monkeypatch.setattr(registry_module, "installed_scripts_directory", lambda: root)
    registry = WorkflowRegistry(configured_profile=CapabilityProfile.PRIVILEGED, discover_repository=False)
    details = registry.get_workflow("delete_duplicate_tuflow_files")
    assert details["available"] is True
    assert details["profile"] == "privileged"
    assert details["requires_explicit_approval"] is True
    assert details["metadata"]["help_safe"] is False
    assert details["help_command"] is None
    for workflow_id in ("plan_tuflow_batch", "run_tuflow_batch"):
        details = registry.get_workflow(workflow_id)
        assert details["available"] is False
        assert "command_prefix" not in details
        assert "help_command" not in details


def test_linked_installed_script_is_unavailable_and_never_returned_as_a_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "site-packages" / "ryan-scripts"
    wrapper = root / "TUFLOW-python" / "log_processing" / "create_log_summary_report.py"
    wrapper.parent.mkdir(parents=True)
    external = tmp_path / "outside_script.py"
    external.write_text("raise RuntimeError('must never execute')\\n", encoding="utf-8")
    try:
        wrapper.symlink_to(external)
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"Symlink creation unavailable on this Windows host: {exc}")

    monkeypatch.setattr(registry_module, "installed_scripts_directory", lambda: root)
    registry = WorkflowRegistry(configured_profile=CapabilityProfile.PRIVILEGED, discover_repository=False)
    detail = registry.get_workflow("tuflow_log_summary")
    assert detail["available"] is False
    assert "command_prefix" not in detail
    assert "linked or junction-traversing" in detail["error"]
    assert external.read_text(encoding="utf-8").startswith("raise RuntimeError")


def test_linked_script_directory_is_not_traversed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "site-packages" / "ryan-scripts"
    link = root / "TUFLOW-python"
    root.mkdir(parents=True)
    external = tmp_path / "external scripts"
    wrapper = external / "log_processing" / "create_log_summary_report.py"
    wrapper.parent.mkdir(parents=True)
    wrapper.write_text("# do not run external wrapper\\n", encoding="utf-8")
    try:
        link.symlink_to(external, target_is_directory=True)
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"Directory symlinks unavailable on this Windows host: {exc}")

    monkeypatch.setattr(registry_module, "installed_scripts_directory", lambda: root)
    registry = WorkflowRegistry(discover_repository=False)
    detail = registry.get_workflow("tuflow_log_summary")
    assert detail["available"] is False
    assert "linked or junction-traversing" in detail["error"]


def test_tuflow_preview_is_discoverable_without_exposing_solver_execution() -> None:
    registry = WorkflowRegistry(
        configured_profile=CapabilityProfile.ANALYSIS, repository_root=Path(__file__).absolute().parents[2]
    )
    details = registry.get_workflow("plan_tuflow_batch")
    assert details["mutation"] == "read_only"
    assert details["help_command"] == [*details["command_prefix"], "--help"]
    assert "--dry-run" in details["required_headless_arguments"]
    assert len(details["resolved_scenarios"]) == 2
    preview = details["resolved_scenarios"][0]["command"]
    assert preview[preview.index("--e1") + 1] == "{event}"
    assert "--var" not in preview
    for scenario in details["resolved_scenarios"]:
        command = scenario["command"]
        assert {"--dry-run", "--compact", "--json", "--no-pause"} <= set(command)
        assert "--run-simulations" not in command
    assert "command_prefix" not in registry.get_workflow("run_tuflow_batch")


def test_approved_runner_example_uses_compact_output_and_keeps_approval_required() -> None:
    registry = WorkflowRegistry(
        configured_profile=CapabilityProfile.PRIVILEGED, repository_root=Path(__file__).absolute().parents[2]
    )
    details = registry.get_workflow("run_tuflow_batch")
    assert details["requires_explicit_approval"] is True
    assert {"--run-simulations", "--no-export", "--compact", "--json", "--no-pause"} <= set(
        details["resolved_scenarios"][0]["command"]
    )


def test_tuflow_catalogue_withholds_commands_from_the_pre_compact_revision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wrapper = tmp_path / "TUFLOW-python/model_management/run_tuflow_simulations.py"
    wrapper.parent.mkdir(parents=True)
    wrapper.write_text('WRAPPER_VERSION = "2026-12-20.2"\n', encoding="utf-8")
    monkeypatch.setattr(registry_module, "installed_scripts_directory", lambda: tmp_path)
    registry = WorkflowRegistry(configured_profile=CapabilityProfile.PRIVILEGED, discover_repository=False)
    for workflow_id in ("plan_tuflow_batch", "run_tuflow_batch"):
        details = registry.get_workflow(workflow_id)
        assert not details["available"]
        assert "command_prefix" not in details
        assert "2026-12-20.3" in details["error"]
