"""Tests for MCP server helper responses."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import patch

import pytest

from ryan_library import api_index, capabilities
from ryan_library.mcp import server
from ryan_library.mcp.server import (
    MAX_COLLECTION_FILES,
    check_repo_health,
    get_workflow,
    inspect_raster_metadata,
    inspect_tuflow_collection,
    inspect_tuflow_result,
    list_workflows,
    tuflow_processor_guidance_resource,
    workflow_catalogue_resource,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
MODULE_11_RESULTS = PROJECT_ROOT / "tests/test_data/tuflow/tutorials/Module_11/results"
MODULE_11_LOGS = PROJECT_ROOT / "tests/test_data/tuflow/tutorials/Module_11/runs/log"


def test_health_reports_installed_distribution_and_profile() -> None:
    health = check_repo_health()

    assert health["ryan_library_version"] != "0.1.0"
    assert health["configured_profile"] == "create"
    assert health["documentation"] == {
        "start": "ryan-tools://guidance/start",
        "engineering": "ryan-tools://guidance/engineering",
        "cli": "ryan-tools guide",
    }
    assert health["catalogue_schema_version"] == "1.0"
    assert health["workflow_count_visible"] > 0
    assert health["workflow_availability_scope"] == "entry_point_only"
    assert health["external_prerequisite_validation"] == "not_performed"
    assert health["active_script_source"] in {"repository_checkout", "installed_distribution", "unavailable"}


def test_generic_discovery_returns_cli_metadata() -> None:
    listing = list_workflows(domain="tuflow")
    assert "error" not in listing
    assert listing["workflow_count"] > 0

    workflow = get_workflow("tuflow_log_summary")
    assert workflow["available"] is True
    assert workflow["help_command"][-1] == "--help"
    assert "execution_note" in workflow


def test_registered_capability_tools_share_catalogue_responses() -> None:
    if server.mcp is None:
        pytest.skip("MCP SDK is not installed")
    mcp = cast("Any", server.mcp)
    query = "rainfall depth"
    missing_id = "nonexistent-capability-xyz"
    cases: tuple[tuple[str, dict[str, object], dict[str, object]], ...] = (
        ("search_capabilities", {"query": query, "limit": 1}, capabilities.search_capabilities(query, limit=1)),
        ("search_capabilities", {"offset": 1}, capabilities.search_capabilities(offset=1)),
        ("describe_capability", {"capability_id": missing_id}, capabilities.describe_capability(missing_id)),
        ("get_example", {"capability_id": missing_id}, capabilities.get_example(missing_id)),
        ("describe_result", {"capability_id": missing_id}, capabilities.describe_result(missing_id)),
        ("list_packages", {}, capabilities.list_packages()),
        ("search_api", {"query": "flow", "limit": 1}, api_index.search_api("flow", limit=1)),
        ("describe_api", {"name": "unknown.example"}, api_index.describe_api("unknown.example")),
    )

    async def exercise() -> None:
        tools: list[Any] = await mcp.list_tools()
        names = {tool.name for tool in tools}
        assert {"list_workflows", "get_workflow"} <= names
        assert {name for name, _, _ in cases} <= names
        for name, arguments, expected in cases:
            response = await mcp.call_tool(name, arguments)
            assert response.structured_content == expected

    asyncio.run(exercise())


@pytest.mark.parametrize("invalid", [True, "1", 1.0])
def test_registered_capability_search_rejects_coerced_limits(invalid: object) -> None:
    exceptions = pytest.importorskip("mcp.server.mcpserver.exceptions")
    if server.mcp is None:
        pytest.skip("MCP SDK is not installed")
    mcp = cast("Any", server.mcp)

    async def exercise() -> None:
        with pytest.raises(exceptions.ToolError, match="limit"):
            await mcp.call_tool("search_capabilities", {"limit": invalid})
        with pytest.raises(exceptions.ToolError, match="limit"):
            await mcp.call_tool("search_api", {"query": "flow", "limit": invalid})

    asyncio.run(exercise())


def test_catalogue_resource_is_valid_json() -> None:
    catalogue = json.loads(workflow_catalogue_resource())

    assert catalogue["configured_profile"] == "create"
    assert catalogue["schema_version"] == "1.0"


def test_raster_metadata_inspection_does_not_modify_input(tmp_path: Path) -> None:
    raster_path = tmp_path / "source metadata.tif"
    raster_path.write_bytes(b"preserved input")
    dataset = SimpleNamespace(
        driver="GTiff",
        width=2,
        height=3,
        count=1,
        dtypes=("float32",),
        crs="EPSG:28350",
        res=(10.0, 10.0),
        transform=(10.0, 0.0, 500000.0, 0.0, -10.0, 7500000.0, 0.0, 0.0, 1.0),
        bounds=SimpleNamespace(left=500000.0, bottom=7499970.0, right=500020.0, top=7500000.0),
        nodata=-9999.0,
    )
    with patch("rasterio.open") as raster_open:
        raster_open.return_value.__enter__.return_value = dataset
        result = inspect_raster_metadata(str(raster_path))

    assert result == {
        "file_name": "source metadata.tif",
        "driver": "GTiff",
        "width": 2,
        "height": 3,
        "count": 1,
        "dtypes": ["float32"],
        "crs": "EPSG:28350",
        "resolution": {"x": 10.0, "y": 10.0},
        "transform": [10.0, 0.0, 500000.0, 0.0, -10.0, 7500000.0, 0.0, 0.0, 1.0],
        "bounds": {"left": 500000.0, "bottom": 7499970.0, "right": 500020.0, "top": 7500000.0},
        "nodata": -9999.0,
    }
    raster_open.assert_called_once_with(raster_path)
    assert raster_path.read_bytes() == b"preserved input"


def test_missing_raster_metadata_returns_error(tmp_path: Path) -> None:
    missing = tmp_path / "missing.tif"
    assert inspect_raster_metadata(str(missing)) == {"error": f"File not found: {missing}"}


def test_inspect_tuflow_result_uses_processor_factory_and_bounds_sample() -> None:
    result_path = MODULE_11_RESULTS / "plot/csv/M11_5m_001_1d_Q.csv"

    result = inspect_tuflow_result(file_path=str(result_path), sample_rows=3)

    assert "error" not in result
    assert result["processor"] == "QProcessor"
    assert result["data_type"] == "Q"
    assert result["dataformat"] == "Timeseries"
    assert result["processed"] is True
    assert result["row_count"] > 3
    assert result["sample_row_count"] == 3
    assert result["sample_truncated"] is True
    assert len(result["sample"]) == 3
    assert "Time" in result["columns"]
    assert result["unit_metadata"]["expected_column_units"] == {"Time": "h", "Q": "m³/s"}


def test_inspect_tuflow_result_filters_location_and_processed_time() -> None:
    result_path = MODULE_11_RESULTS / "plot/csv/M11_5m_001_1d_Q.csv"

    result = inspect_tuflow_result(
        file_path=str(result_path),
        locations=["ds1"],
        minimum_time=1.0,
        maximum_time=2.0,
        sample_rows=3,
    )

    assert "error" not in result
    assert result["applied_entity_filter"] == ["ds1"]
    assert result["time_filter"] == {
        "minimum_time": 1.0,
        "maximum_time": 2.0,
        "applied": True,
        "row_count_before": 181,
        "row_count_after": 61,
    }
    assert {row["Chan ID"] for row in result["sample"]} == {"ds1"}
    assert all(1.0 <= row["Time"] <= 2.0 for row in result["sample"])


def test_inspect_tuflow_result_supports_tlf_processor() -> None:
    log_path = MODULE_11_LOGS / "M11_5m_001.tlf"

    result = inspect_tuflow_result(file_path=str(log_path), sample_rows=1)

    assert "error" not in result
    assert result["processor"] == "TLFProcessor"
    assert result["data_type"] == "TLF"
    assert result["row_count"] == 1
    assert result["sample"][0]["EndStatus"] == "Simulation FINISHED"


def test_inspect_tuflow_collection_summarizes_processors_and_combined_sample() -> None:
    file_paths = [
        str(MODULE_11_LOGS / "M11_5m_001.tlf"),
        str(MODULE_11_LOGS / "M11_5m_002.tlf"),
    ]

    result = inspect_tuflow_collection(
        file_paths=file_paths,
        sample_rows=1,
        include_combined_sample=True,
    )

    assert "error" not in result
    assert result["requested_file_count"] == 2
    assert result["processed_file_count"] == 2
    assert result["collection_processor_count"] == 2
    assert result["data_type_counts"] == {"TLF": 2}
    assert result["dataformat_counts"] == {"TLF": 2}
    assert result["duplicate_groups"] == []
    assert result["errors"] == []
    assert result["combined"]["row_count"] == 2
    assert result["combined"]["sample_row_count"] == 1


def test_inspect_tuflow_collection_reports_per_file_errors() -> None:
    valid_path = MODULE_11_LOGS / "M11_5m_001.tlf"
    missing_path = MODULE_11_LOGS / "missing.tlf"

    result = inspect_tuflow_collection(file_paths=[str(valid_path), str(missing_path)])

    assert "error" not in result
    assert result["requested_file_count"] == 2
    assert result["collection_processor_count"] == 1
    assert result["errors"] == [{"file_path": str(missing_path), "error": f"File not found: {missing_path}"}]


def test_inspect_tuflow_collection_filters_data_types_case_insensitively() -> None:
    csv_directory = MODULE_11_RESULTS / "plot/csv"
    file_paths = [
        str(csv_directory / "M11_5m_001_1d_Q.csv"),
        str(csv_directory / "M11_5m_001_1d_H.csv"),
    ]

    result = inspect_tuflow_collection(file_paths=file_paths, data_types=["q", "missing"])

    assert "error" not in result
    assert result["processed_file_count"] == 2
    assert result["collection_processor_count"] == 1
    assert result["available_data_types"] == ["H", "Q"]
    assert result["requested_data_types"] == ["missing", "q"]
    assert result["unknown_data_types"] == ["missing"]
    assert result["data_type_counts"] == {"Q": 1}
    assert result["processors"][0]["processor"] == "QProcessor"


def test_tuflow_inspection_limits_are_enforced() -> None:
    assert inspect_tuflow_result(file_path="unused.tlf", sample_rows=21) == {
        "error": "sample_rows must be between 0 and 20."
    }
    assert inspect_tuflow_collection(file_paths=[]) == {"error": "file_paths must contain at least one file."}
    too_many_paths = [f"file-{index}.tlf" for index in range(MAX_COLLECTION_FILES + 1)]
    assert inspect_tuflow_collection(file_paths=too_many_paths) == {
        "error": f"file_paths is limited to {MAX_COLLECTION_FILES} files per call."
    }
    assert inspect_tuflow_result(file_path="unused.tlf", minimum_time=2.0, maximum_time=1.0) == {
        "error": "minimum_time must be less than or equal to maximum_time."
    }


def test_tuflow_processor_guidance_resource_is_valid_json() -> None:
    guidance = json.loads(tuflow_processor_guidance_resource())

    assert guidance["mcp_tools"]["inspect_tuflow_collection"]["filters"] == [
        "locations",
        "data_types",
        "minimum_time",
        "maximum_time",
    ]
    assert "BaseProcessor.from_file" in guidance["python_api"]["single_file_pattern"]
    assert "source_column_units" in guidance["unit_semantics"]
    assert "source_measurement_units" in guidance["unit_semantics"]
    assert "get_processors_by_data_type" in guidance["python_api"]["collection_methods"]


def test_workflow_discovery_is_paginated() -> None:
    first = list_workflows(limit=3)
    second = list_workflows(limit=3, offset=first["next_offset"])
    assert first["returned_count"] == 3
    assert first["workflow_count"] > first["returned_count"]
    assert first["has_more"] is True
    assert first["next_offset"] == 3
    assert second["offset"] == 3
    assert not {w["id"] for w in first["workflows"]} & {w["id"] for w in second["workflows"]}
    offset = 0
    collected: list[str] = []
    while True:
        page = list_workflows(limit=3, offset=offset)
        collected.extend(w["id"] for w in page["workflows"])
        if not page["has_more"]:
            assert page["next_offset"] is None
            break
        offset = page["next_offset"]
    assert len(collected) == len(set(collected)) == first["workflow_count"]


def test_default_workflow_page_is_small() -> None:
    result = list_workflows()
    assert result["limit"] == 10
    assert result["returned_count"] == len(result["workflows"]) <= 10


@pytest.mark.parametrize("limit", [0, -1, 26])
def test_invalid_workflow_page_size_is_rejected(limit: int) -> None:
    assert "error" in list_workflows(limit=limit)


def test_negative_workflow_offset_is_rejected() -> None:
    assert "error" in list_workflows(offset=-1)


def test_workflow_search_combines_case_insensitive_keywords_and_domain() -> None:
    result = list_workflows(query="TuFlOw LOG", domain="tuflow")
    assert result["workflow_count"] > 0
    for workflow in result["workflows"]:
        assert workflow["domain"] == "tuflow"
        searchable = " ".join((workflow["id"], workflow["title"], workflow["domain"], workflow["purpose"])).casefold()
        assert "tuflow" in searchable
        assert "log" in searchable
    assert list_workflows(query="no-such-workflow-xyz")["workflows"] == []
    assert list_workflows(offset=100000)["next_offset"] is None


def test_health_and_explicit_catalogue_are_not_truncated() -> None:
    catalogue = json.loads(workflow_catalogue_resource())
    assert len(catalogue["workflows"]) == catalogue["workflow_count"]
    assert catalogue["workflow_count"] > 10
    health = check_repo_health()
    assert health["workflow_count_visible"] == catalogue["workflow_count"]


def test_domain_overview_paginates_domains_not_workflows() -> None:
    full = json.loads(workflow_catalogue_resource())
    overview = list_workflows(overview=True, include_unavailable=True, limit=1)
    assert overview["overview"] is True
    assert overview["workflow_count"] == full["workflow_count"] > 10
    assert overview["domain_count"] == len(overview["domains"]) > 1
    assert overview["limit"] == 1
    assert overview["returned_count"] == 1
    assert overview["has_more"] is True
    assert overview["next_offset"] == 1
    assert "workflows" not in overview

    rows: list[dict[str, Any]] = []
    offset = 0
    while True:
        page = list_workflows(overview=True, include_unavailable=True, limit=1, offset=offset)
        rows.extend(page["domain_overview"])
        assert page["workflow_count"] == overview["workflow_count"]
        assert page["domain_count"] == overview["domain_count"]
        if not page["has_more"]:
            assert page["next_offset"] is None
            break
        offset = page["next_offset"]

    assert [row["domain"] for row in rows] == overview["domains"]
    assert sum(row["workflow_count"] for row in rows) == full["workflow_count"]
    for row in rows:
        assert len(row["examples"]) <= 3
        assert all(set(example) == {"id", "title", "available"} for example in row["examples"])

    past_end = list_workflows(overview=True, include_unavailable=True, limit=1, offset=1000)
    assert past_end["workflow_count"] == full["workflow_count"]
    assert past_end["domain_count"] == len(rows)
    assert past_end["domain_overview"] == []
    assert past_end["returned_count"] == 0
    assert past_end["next_offset"] is None
    assert past_end["has_more"] is False


def test_domain_overview_unknown_and_narrowed_queries() -> None:
    crop = list_workflows(overview=True, domain="GDAL", query="crop", include_unavailable=True)
    assert crop["workflow_count"] == 1
    assert crop["domain_count"] == 1
    assert crop["domain_overview"][0]["examples"] == [
        {"id": "clip_rasters_to_polygon", "title": "Clip Rasters To Polygon", "available": True}
    ]
    missing = list_workflows(overview=True, query="nonexistent-keyword-xyz", include_unavailable=True)
    assert missing["workflow_count"] == 0
    assert missing["domain_count"] == 0
    assert missing["domains"] == missing["domain_overview"] == []
    assert missing["returned_count"] == 0
    assert missing["next_offset"] is None


@pytest.mark.parametrize("limit", [0, -1, 26, 1.5, True])
def test_overview_invalid_page_size_is_rejected(limit: Any) -> None:
    assert "error" in list_workflows(overview=True, limit=limit)


@pytest.mark.parametrize("offset", [-1, 1.2, True])
def test_overview_invalid_offset_is_rejected(offset: Any) -> None:
    assert "error" in list_workflows(overview=True, offset=offset)


@pytest.mark.parametrize("overview", [1, None, "true", 0])
def test_overview_requires_boolean(overview: Any) -> None:
    assert list_workflows(overview=overview) == {"error": "overview must be a boolean."}


def test_overview_rejects_profile_escalation() -> None:
    from ryan_library.mcp import server as server_module
    from ryan_library.mcp.registry import WorkflowRegistry

    with patch.object(server_module, "REGISTRY", WorkflowRegistry(configured_profile="analysis")):
        error = server_module.list_workflows(overview=True, profile="privileged", include_unavailable=True)
        assert "exceeds configured profile" in error["error"]
        narrowed = server_module.list_workflows(overview=True, profile="core", include_unavailable=True)
        assert narrowed["workflow_count"] == 0


def test_processor_metadata_distinguishes_expected_and_declared_units(tmp_path: Path) -> None:
    q = tmp_path / "Run_01.0p_0060m_TP01_1d_Q.csv"
    q.write_text("Index,Time (h),Q C1 [run]\n1,0,1\n2,1,2\n", encoding="utf-8")
    po = tmp_path / "Run_01.0p_0060m_TP01_PO.csv"
    po.write_text("Dummy,Time,H (metre),Q\nDummy,Time,Loc,Loc\nDummy,0,10,2\nDummy,1,11,3\n", encoding="utf-8")
    q_metadata = inspect_tuflow_result(str(q), sample_rows=0)["unit_metadata"]
    assert q_metadata["expected_column_units"] == {"Time": "h", "Q": "m³/s"}
    assert q_metadata["source_column_units"] == {"Time": "h"}
    assert q_metadata["source_measurement_units"] == {}
    po_metadata = inspect_tuflow_result(str(po), sample_rows=0)["unit_metadata"]
    assert po_metadata["expected_column_units"] == {"Time": "h"}
    assert po_metadata["source_column_units"] == {}
    assert po_metadata["source_measurement_units"] == {"H": "metre"}
    assert po_metadata["expected_measurement_units"]["H"] == "m"
    assert po_metadata["expected_measurement_units"]["Q"] == "m³/s"
    assert po_metadata["measurement_unit_columns"] == ["Value", "AbsValue"]


def test_api_cli_uses_same_search_and_exact_lookup(capsys: pytest.CaptureFixture[str]) -> None:
    from ryan_library.cli.catalogue import main

    assert main(["api", "search", "flow", "--limit", "1", "--json"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert data == api_index.search_api("flow", limit=1)
    if data["matches"]:
        name = data["matches"][0]["name"]
        assert main(["api", "describe", name]) == 0
        assert json.loads(capsys.readouterr().out) == api_index.describe_api(name)
    assert main(["api", "search", "flow", "--limit", "26"]) == 1
    assert "error" in json.loads(capsys.readouterr().out)
