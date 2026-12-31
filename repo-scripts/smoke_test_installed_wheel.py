"""Smoke-test ryan-tools and separately installed PyPI dependencies."""

from __future__ import annotations

import argparse
import asyncio
import csv
import importlib.metadata
import importlib.resources
import importlib.util
import os
import re
import shlex
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, cast

import culvert_solver
import numpy as np
import run_hy8
from mcp.server.mcpserver.exceptions import ToolError
from packaging.requirements import Requirement
from ryan_hydrology.functions.hydrology.event_frequency import aep_from_one_in_x, aep_percent_to_fraction
from smoke_test_installed_rorb import check_installed_rorb_readers, require_installed_below

import ryan_library
import vendor
import vendor.simil as vendor_simil
from ryan_library.capabilities import describe_capability, get_example, search_capabilities
from ryan_library.cli.tuflow_runner import parse_arguments as parse_runner_arguments
from ryan_library.functions.geometry import find_similarity_transform
from ryan_library.functions.path_stuff import sanitize_windows_filename
from ryan_library.mcp.guides import ENGINEERING_URI, START_URI, engineering_guide, start_guide
from ryan_library.mcp.installed_scripts import available_wrappers, copy_wrapper
from ryan_library.mcp.registry import WorkflowRegistry
from ryan_library.mcp.server import REGISTRY as SERVER_REGISTRY
from ryan_library.mcp.server import list_workflows, mcp


def _check_installed_import_isolation(expected_root: Path) -> None:
    """Verify lightweight imports in a fresh subprocess using only the wheel root."""
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(expected_root)
    environment["PYTHONNOUSERSITE"] = "1"
    environment.pop("RYAN_TOOLS_REPOSITORY_ROOT", None)
    probe = Path(__file__).with_name("check_compatibility_imports.py")
    with TemporaryDirectory(prefix="ryan-wheel-import-isolation-") as directory:
        result = subprocess.run(  # noqa: S603 - Run the repository import probe in an isolated temporary directory.
            [sys.executable, "-B", str(probe), "--expected-root", str(expected_root)],
            cwd=directory,
            env=environment,
            check=False,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=30,
            stdin=subprocess.DEVNULL,
        )
    if result.returncode != 0:
        msg = f"Wheel import isolation failed: {(result.stdout + result.stderr)[-1600:]}"
        raise RuntimeError(msg)
    print("Wheel import-isolation and physical-origin check passed.")


def _check_installed_scripts() -> None:
    """Require every catalogued script to resolve without a checkout."""
    registry = WorkflowRegistry(discover_repository=False, configured_profile="privileged")
    if registry.repository_root is not None or registry.scripts_directory is None:
        msg = "Installed wheel cannot locate its sibling ryan-scripts directory without a checkout."
        raise RuntimeError(msg)
    for workflow in registry.list_workflows(include_unavailable=True)["workflows"]:
        if workflow["execution_kind"] == "script" and not workflow["available"]:
            msg = f"Installed wheel is missing catalogued script {workflow['id']}."
            raise RuntimeError(msg)


def _check_installed_curated_keywords(registry: WorkflowRegistry) -> None:
    """Check curated keywords using only the wheel catalogue and canonical IDs."""
    for domain, query, workflow_id in (
        ("gdal", "CrOp", "clip_rasters_to_polygon"),
        ("gdal", "cropping", "clip_rasters_to_polygon"),
        ("gdal", "pyramids", "build_external_overviews"),
        ("tuflow", "logs", "tuflow_log_summary"),
    ):
        result = registry.list_workflows(domain=domain, query=query, include_unavailable=True)
        ids = [item["id"] for item in result["workflows"]]
        if workflow_id not in ids or len(ids) != len(set(ids)):
            msg = f"Installed workflow discovery failed for {domain}/{query}: {ids}"
            raise RuntimeError(msg)
        detail = registry.get_workflow(workflow_id)
        if query.casefold() not in {keyword.casefold() for keyword in detail["keywords"]}:
            msg = f"Installed keywords missing for {workflow_id}: {detail['keywords']}"
            raise RuntimeError(msg)


def _check_installed_keyword_discovery() -> None:
    """Prove discovery using only packaged catalogues and the actual installed wheel."""
    registry = WorkflowRegistry(discover_repository=False, configured_profile="privileged")
    _check_installed_curated_keywords(registry)
    if SERVER_REGISTRY.repository_root is not None:
        msg = "Installed MCP server unexpectedly discovered the source checkout."
        raise RuntimeError(msg)
    full = list_workflows(include_unavailable=True, limit=25)
    overview = list_workflows(overview=True, include_unavailable=True, limit=1)
    if (
        overview["workflow_count"] <= len(full["workflows"])
        or overview["domain_count"] != len(overview["domains"])
        or overview["returned_count"] != 1
        or "workflows" in overview
    ):
        msg = "Installed MCP overview omitted full totals or leaked workflow payloads."
        raise RuntimeError(msg)
    domains: list[dict[str, Any]] = []
    for offset in range(overview["domain_count"]):
        page = list_workflows(overview=True, include_unavailable=True, limit=1, offset=offset)
        domains.extend(page["domain_overview"])
    if sum(row["workflow_count"] for row in domains) != overview["workflow_count"]:
        msg = "Installed MCP overview domain counts do not sum to the visible catalogue."
        raise RuntimeError(msg)
    if any(len(row["examples"]) > 3 for row in domains):
        msg = "Installed MCP overview returned more than three examples per domain."
        raise RuntimeError(msg)
    crop = list_workflows(domain="gdal", query="crop", include_unavailable=True)
    if "clip_rasters_to_polygon" not in {item["id"] for item in crop["workflows"]}:
        msg = "Installed MCP tool failed keyword discovery for raster crop."
        raise RuntimeError(msg)
    if list_workflows(overview=True, query="never-matches-xyz", include_unavailable=True)["domain_count"] != 0:
        msg = "Installed MCP overview did not return an empty page for unknown terms."
        raise RuntimeError(msg)
    print("Wheel-only MCP keyword search and domain overview passed.")


def _check_installed_recipes() -> None:
    """Find packaged workflows by task and verify their contracts outside the checkout."""
    targets = {
        "screen pipe sizes": "crossing.screen_pipe_sizes",
        "PMP storm transfer": "rainfall.check_storm_export",
        "TUFLOW coincident tailwater assessment": "crossing.tuflow_tailwater",
        "rectangular floodway": "crossing.rectangular_critical_depth",
        "dataset inventory": "rainfall.datapack_inventory",
        "critical duration": "tuflow.critical_event_report",
        "identify a critical duration": "tuflow.critical_event_report",
        "catchment characteristics": "regional.catchment_flow",
        "at-site frequency": "frequency.compare_regional",
        "storm export": "rainfall.check_storm_export",
        "design storm": "rainfall.ifd_to_tuflow",
        "coincident tailwater": "crossing.tuflow_tailwater",
    }
    specialists = {
        "ryan_core": {
            "convert discharge": "units.convert_value",
            "compare ensemble median with selected observation": "ensemble.summarise_ensemble",
        },
        "ryan_crossings": {
            "culvert headwater": "crossing.assess_scenario",
            "check a culvert limit": "crossing.assess_scenario",
        },
        "ryan_hydrology": {
            "rainfall depth": "rainfall.read_bom_ifd_csv",
            "extract 30-minute 1% AEP rainfall depth": "rainfall.read_bom_ifd_csv",
        },
        "ryan_spatial": {"QGIS layer source": "spatial.local_source_path"},
        "ryan_tuflow": {"TUFLOW filename": "tuflow.parse_run"},
        "pyrorb": {"RORB storm routing": "rorb.calculate_storm"},
    }
    for package, queries in specialists.items():
        # Supported older distributions can predate capability metadata.
        dist = importlib.metadata.distribution(package)
        if Path(str(dist.locate_file(f"{package}/capabilities.json"))).is_file():
            targets.update(queries)
    for query, key in targets.items():
        found = search_capabilities(query, limit=3)
        matches = cast("list[dict[str, str]]", found["matches"])
        if key not in {row["id"] for row in matches}:
            msg = f"Missing installed recipe for {query}: {found}"
            raise RuntimeError(msg)
        contract = describe_capability(key)
        recipe = get_example(key)
        if contract.get("package") == "ryan-tools" and contract.get("scope") != "recipe":
            msg = f"Composite recipe presented as a single function: {key}"
            raise RuntimeError(msg)
        if not contract.get("inputs") or not contract.get("result") or not recipe.get("expected"):
            msg = f"Incomplete engineering contract for {key}"
            raise RuntimeError(msg)
        if key in {"rainfall.ifd_to_tuflow", "crossing.tuflow_tailwater"} and not recipe.get("fixtures"):
            msg = f"Missing synthetic input for {key}"
            raise RuntimeError(msg)
        compile(str(recipe["example"]), key, "exec")


async def _check_installed_guides(installed_server: Any) -> None:
    """Read both guides through the installed SDK outside the checkout."""
    for uri, expected in ((START_URI, start_guide()), (ENGINEERING_URI, engineering_guide())):
        (entry,) = await installed_server.read_resource(uri)
        if entry.content != expected or entry.mime_type != "text/markdown":
            msg = f"Installed MCP guide differs from packaged Markdown at {uri}"
            raise RuntimeError(msg)


async def _check_installed_overview_validation() -> None:
    """Reject coercion at the actual installed tool's SDK validation boundary."""
    if mcp is None:
        msg = "Registered-tool wheel acceptance requires the optional MCP SDK."
        raise RuntimeError(msg)
    installed_server = cast("Any", mcp)
    await _check_installed_guides(installed_server)
    tools: list[Any] = await installed_server.list_tools()
    tool = next(tool for tool in tools if tool.name == "list_workflows")
    schema = tool.input_schema["properties"]["overview"]
    if schema["type"] != "boolean" or schema["default"] is not False:
        msg = f"Installed MCP overview schema changed: {schema}"
        raise RuntimeError(msg)
    for mode in ({}, {"overview": False}, {"overview": True}):
        response = await installed_server.call_tool(
            "list_workflows", {"domain": "gdal", "query": "crop", "include_unavailable": True, **mode}
        )
        result = response.structured_content
        if mode.get("overview", False):
            workflows = result["domain_overview"][0]["examples"]
            valid_mode = result["overview"] is True and "workflows" not in result
        else:
            workflows = result["workflows"]
            valid_mode = "overview" not in result
        if not valid_mode or result["workflow_count"] != 1 or workflows[0]["id"] != "clip_rasters_to_polygon":
            msg = "Installed MCP tool did not preserve normal and overview crop discovery."
            raise RuntimeError(msg)
    for invalid in (0, 1, "true", "false", None):
        try:
            await installed_server.call_tool("list_workflows", {"overview": invalid})
        except ToolError as exc:
            if "overview" not in str(exc):
                msg = "Installed MCP tool failed outside overview argument validation."
                raise RuntimeError(msg) from exc
        else:
            msg = f"Installed MCP tool accepted non-boolean overview: {invalid!r}"
            raise RuntimeError(msg)
    print("Wheel-only registered MCP overview boolean validation passed.")


def _check_installed_wrapper_copy() -> None:
    """Check wrapper discovery and a byte-for-byte copy from the installed wheel."""
    if "culvert.py" not in available_wrappers():
        msg = "Installed wheel cannot enumerate its curated wrappers."
        raise RuntimeError(msg)
    with TemporaryDirectory(prefix="ryan-tools-script-copy-") as directory:
        target = copy_wrapper("culvert.py", Path(directory))
        source = Path(ryan_library.__file__).absolute().parent.parent / "ryan-scripts" / "culvert.py"
        if target.read_bytes() != source.read_bytes():
            msg = "Installed wrapper copy differs from the packaged source."
            raise RuntimeError(msg)

        from contextlib import redirect_stdout
        from io import StringIO

        from ryan_library.functions.wrapper_utils import print_wrapper_banner

        renamed = target.with_name("my_project_culverts.py")
        target.rename(renamed)
        original_bytes = renamed.read_bytes()
        output = StringIO()
        with redirect_stdout(output):
            print_wrapper_banner(wrapper_file=renamed, wrapper_version="2000-01-01.1", wrapper_source="culvert.py")
        if "WARNING:" not in output.getvalue() or "culvert.py (" not in output.getvalue():
            msg = "Installed wrapper banner did not warn about an older renamed copy."
            raise RuntimeError(msg)
        if renamed.read_bytes() != original_bytes:
            msg = "Installed wrapper banner changed a user's copied script."
            raise RuntimeError(msg)


def _run_installed_wrapper(
    relative: str, work: Path, expected_root: Path, *arguments: str
) -> subprocess.CompletedProcess[str]:
    """Copy from the wheel and execute outside the checkout, importing only its installed library."""
    script = copy_wrapper(relative, work, overwrite=True)
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(expected_root)
    environment["PYTHONNOUSERSITE"] = "1"
    environment.pop("RYAN_TOOLS_REPOSITORY_ROOT", None)
    return subprocess.run(  # noqa: S603 - Run the installed wrapper with synthetic fixture arguments.
        [sys.executable, str(script), *arguments],
        cwd=work,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=60,
        stdin=subprocess.DEVNULL,
    )


def _check_installed_po_labels(expected_root: Path, work: Path) -> None:
    """Exercise a copied wheel's PO label CLI with disposable SQLite records."""
    # Exercise a pure-stdlib GIS-labelled wrapper from the installed wheel,
    # without relying on a source checkout or proprietary project data.
    # This is deliberately a SQLite/GPKG-like fixture, not GDAL acceptance.
    po_source = work / "2d_po_wheel_café.gpkg"
    with closing(sqlite3.connect(po_source)) as connection:
        connection.execute("CREATE TABLE gpkg_contents (table_name TEXT, data_type TEXT)")
        connection.execute("INSERT INTO gpkg_contents VALUES ('2d_po_wheel', 'features')")
        connection.execute('CREATE TABLE "2d_po_wheel" (fid INTEGER PRIMARY KEY, Label TEXT, Comment TEXT)')
        connection.execute(
            'INSERT INTO "2d_po_wheel" VALUES (?, ?, ?)',
            (1, "PO_Installed", "wheel fixture"),
        )
        connection.commit()
    unchanged = po_source.read_bytes()
    po_result = _run_installed_wrapper(
        "TUFLOW-python/po_and_timeseries/generate_2d_po_label_list.py",
        work,
        expected_root,
        str(po_source),
        "--layer",
        "2d_po_wheel",
    )
    po_output = po_source.with_suffix(".txt")
    if po_result.returncode != 0 or not po_output.is_file():
        msg = f"Wheel-installed 2d_po label export failed: {(po_result.stdout + po_result.stderr)[-1000:]}"
        raise RuntimeError(msg)
    text_output = po_output.read_text(encoding="utf-8")
    if "'PO_Installed'," not in text_output or "# wheel fixture" not in text_output:
        msg = "Wheel-installed 2d_po label export had unexpected records."
        raise RuntimeError(msg)
    if po_source.read_bytes() != unchanged:
        msg = "Wheel-installed 2d_po label export modified its input."
        raise RuntimeError(msg)


def _check_installed_tuflow_wrappers(expected_root: Path, work: Path) -> None:
    """Exercise wheel-only TUFLOW wrappers without a licensed solver or model."""
    for relative in (
        "TUFLOW-python/model_management/check_tuflow_inputs.py",
        "TUFLOW-python/model_management/run_tuflow_simulations.py",
    ):
        help_result = _run_installed_wrapper(relative, work, expected_root, "--help")
        if help_result.returncode != 0 or "usage:" not in help_result.stdout.lower():
            msg = f"Wheel-installed {relative} failed --help: {(help_result.stdout + help_result.stderr)[-900:]}"
            raise RuntimeError(msg)

    command_file = work / "tuflow_model_selections.txt"
    model = Path(r"C:\models\Missing.tcf") if os.name == "nt" else work / "Missing.tcf"
    solver = Path(r"C:\not-installed\TUFLOW_iSP_w64.exe") if os.name == "nt" else work / "TUFLOW_iSP_w64.exe"
    command_file.write_text(f'TUFLOW.exe -e1 Synthetic "{model}"\n', encoding="utf-8")
    original = command_file.read_bytes()
    result = _run_installed_wrapper(
        "TUFLOW-python/model_management/run_tuflow_simulations.py",
        work,
        expected_root,
        "--mode",
        "textfiles",
        "--input-file",
        str(command_file),
        "--no-tcf",
        "--solver-exe",
        str(solver),
        "--export-only",
        "--no-pause",
    )
    if result.returncode != 0:
        msg = f"Wheel-installed TUFLOW runner's safe export-only mode failed: {(result.stdout + result.stderr)[-1600:]}"
        raise RuntimeError(msg)
    export = work / "run_tuflow_simulations.txt"
    history = work / "run_tuflow_simulations_runs.csv"
    if not export.is_file() or history.exists() or command_file.read_bytes() != original:
        msg = "Wheel-installed TUFLOW export-only changed input, failed to export TXT or created execution history."
        raise RuntimeError(msg)
    if not export.read_text(encoding="utf-8").strip():
        msg = "Wheel-installed TUFLOW runner exported empty command text."
        raise RuntimeError(msg)


def _check_installed_wrapper_behaviour(expected_root: Path) -> None:
    """Run nondestructive CLI/output/exit checks on wrappers copied from the *installed wheel*."""
    with TemporaryDirectory(prefix="ryan-tools-wheel-behaviour-") as temporary:
        work = Path(temporary)
        input_dir = work / "input"
        input_dir.mkdir()
        (input_dir / "ABC-001_Rev2.txt").write_text("one", encoding="utf-8")
        (input_dir / "XYZ-002_Rev1.txt").write_text("two", encoding="utf-8")
        output_dir = work / "output"

        for wrapper in (
            "file-management-python/file_inventory.py",
            "file-management-python/list_files_recursive.py",
        ):
            help_result = _run_installed_wrapper(wrapper, work, expected_root, "--help")
            if help_result.returncode != 0 or "usage:" not in help_result.stdout.lower():
                msg = f"Wheel-installed {wrapper} failed --help: {(help_result.stdout + help_result.stderr)[-700:]}"
                raise RuntimeError(msg)

        inventory = _run_installed_wrapper(
            "file-management-python/file_inventory.py",
            work,
            expected_root,
            str(input_dir),
            "--output-directory",
            str(output_dir),
            "--basename",
            "wheel-inventory",
            "--no-excel",
            "--no-pause",
        )
        if inventory.returncode != 0:
            msg = (
                f"Wheel-installed file_inventory.py CSV export failed: {(inventory.stdout + inventory.stderr)[-1000:]}"
            )
            raise RuntimeError(msg)
        exported = output_dir / "wheel-inventory.csv"
        if not exported.is_file() or (output_dir / "wheel-inventory.xlsx").exists():
            msg = "Wheel-installed file_inventory.py did not honour output/default overrides."
            raise RuntimeError(msg)
        with exported.open(encoding="utf-8-sig", newline="") as stream:
            rows = list(csv.DictReader(stream))
        if len(rows) != 2 or {row["filename"] for row in rows} != {"ABC-001_Rev2.txt", "XYZ-002_Rev1.txt"}:
            msg = "Wheel-installed file_inventory.py returned unexpected CSV records."
            raise RuntimeError(msg)

        invalid = _run_installed_wrapper(
            "file-management-python/file_inventory.py",
            work,
            expected_root,
            "--basename",
            "invalid/subdirectory",
            "--no-excel",
            "--no-pause",
        )
        if invalid.returncode != 2 or (work / "invalid").exists():
            msg = f"Wheel-installed file inventory validation/exit contract failed: {invalid.returncode}"
            raise RuntimeError(msg)

        listing = _run_installed_wrapper(
            "file-management-python/list_files_recursive.py",
            work,
            expected_root,
            "--input_directories",
            str(input_dir),
            "--no-pause",
        )
        listing_path = input_dir / "filenames.txt"
        if listing.returncode != 0 or not listing_path.is_file():
            msg = f"Wheel-installed recursive listing failed: {(listing.stdout + listing.stderr)[-1000:]}"
            raise RuntimeError(msg)
        lines = listing_path.read_text(encoding="utf-8").splitlines()
        if str(input_dir / "ABC-001_Rev2.txt") not in lines or str(input_dir / "XYZ-002_Rev1.txt") not in lines:
            msg = "Wheel-installed recursive listing has missing source paths."
            raise RuntimeError(msg)

        _check_installed_po_labels(expected_root, work)
        _check_installed_tuflow_wrappers(expected_root, work)

        print("Wheel-only wrapper behaviour passed: help, CSV, invalid input, file listing, PO labels, TUFLOW TXT.")


def _check_vendored_similarity() -> None:
    """Verify the installed simil algorithm without loading PyHMA."""
    if "vendor.PyHMA" in sys.modules:
        msg = "Importing vendored simil unexpectedly loads PyHMA."
        raise RuntimeError(msg)

    source = np.array([[0, 0, 0], [0, 2, 2], [2, 3, 1], [3, 1, 2], [1, 1, 3]], dtype=np.float64)
    target = np.array([[3, 7, 5], [6, 7, 2], [4.5, 4, 0.5], [6, 2.5, 3.5], [7.5, 5.5, 3.5]])
    multiplier, rotation, translation = find_similarity_transform(source, target)
    transformed = (multiplier * rotation @ source.T + translation).T
    if not np.isclose(multiplier, 1.5) or not np.allclose(transformed, target, atol=1e-10):
        msg = "Installed vendored similarity transform failed its known-control-point check."
        raise RuntimeError(msg)


def _check_installed_initialiser_resources() -> None:
    """Require the migrated CLI registration and all canonical templates in the wheel."""
    distribution = importlib.metadata.distribution("ryan-tools")
    scripts = [
        entry.value
        for entry in distribution.entry_points
        if entry.group == "console_scripts" and entry.name == "tuflow-initialiser"
    ]
    expected = "ryan_library.orchestrators.tuflow.initialiser.cli:main"
    if scripts != [expected]:
        msg = f"Installed wheel initialiser entry point differs from {expected}: {scripts}"
        raise RuntimeError(msg)
    templates = importlib.resources.files("ryan_library.resources.tuflow_templates")
    for filename in (
        "model/BOUND_01.tbc",
        "model/EVENTS_01.tef",
        "model/GEOM_01.tgc",
        "model/Materials_01.csv",
        "model/Soil_01.tsoilf",
        "runs/Create_Empties.tcf",
        "runs/__project___01_~s2~_~s1~_~e1~_~e2~_~e4~_~e3~_~e5~_~s4~.tcf",
        "runs/empties.bat",
        "runs/model_cell_sizes_01.trd",
        "runs/run_times_01.trd",
    ):
        if not templates.joinpath(filename).is_file():
            msg = f"Installed wheel is missing initialiser template {filename}"
            raise RuntimeError(msg)
    print("Installed initialiser entry point and canonical TUFLOW templates verified.")


def _check_installed_script_help() -> None:
    """Run only help for representative installed CLI wrappers, without a checkout."""
    if importlib.util.find_spec("geopandas") is None:
        # The isolated wheel smoke intentionally uses --no-deps. Do not claim
        # full CLI readiness when runtime GIS dependencies are absent.
        print("CLI --help not exercised: isolated --no-deps environment lacks geopandas.")
        return
    scripts_directory = Path(ryan_library.__file__).absolute().parent.parent / "ryan-scripts"
    for relative in ("culvert.py", "floodway.py"):
        script = scripts_directory / relative
        result = subprocess.run(  # noqa: S603 - Probe the installed wrapper's help with this interpreter.
            [sys.executable, str(script), "--help"],
            check=False,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=30,
        )
        if result.returncode != 0 or not result.stdout.strip():
            msg = f"Installed {relative} --help failed (exit {result.returncode}): {result.stderr[-500:]}"
            raise RuntimeError(msg)


def _check_documented_workflows() -> None:
    """Parse the packaged README preview without launching TUFLOW or executing Markdown."""
    readme = importlib.metadata.distribution("ryan-tools").metadata["Description"]
    preview = re.search(r"^tuflow-runner (.+)$", readme, re.MULTILINE)
    if preview is None:
        msg = "The wheel description is missing the TUFLOW preview example."
        raise RuntimeError(msg)
    tokens = shlex.split(preview[1])
    args = parse_runner_arguments(tokens, installed=True)
    if "--dry-run" not in tokens or not args.compact or not args.json or args.gpu != ["0", "1"]:
        msg = "The documented TUFLOW preview must remain a compact, two-GPU JSON dry run."
        raise RuntimeError(msg)
    percent = aep_from_one_in_x(100)
    if percent != 1.0 or aep_percent_to_fraction(percent) != 0.01:
        msg = "The installed Ryan Hydrology conversion disagrees with the 1% AEP example."
        raise RuntimeError(msg)


def _check_sibling_wheels(expected_root: Path) -> None:
    """Reject missing sibling distributions, wrong versions or accidental global imports."""
    requirements = [Requirement(raw) for raw in importlib.metadata.requires("ryan-tools") or []]
    for sibling in ("core", "crossings", "hydrology", "spatial", "tuflow"):
        name = f"ryan-{sibling}"
        distribution = importlib.metadata.distribution(name)
        marker = Path(str(distribution.locate_file(f"ryan_{sibling}/py.typed")))
        require_installed_below(str(marker), expected_root, name)
        matches = [req for req in requirements if req.name == name and req.marker is None]
        if (
            not marker.is_file()
            or len(matches) != 1
            or matches[0].extras != {"full"}
            or matches[0].url is not None
            or distribution.version not in matches[0].specifier
        ):
            msg = f"Missing typing marker or unmatched sibling release for {name} {distribution.version}"
            raise RuntimeError(msg)


def main(argv: list[str] | None = None) -> int:
    """Verify metadata, import locations, resources and small public operations."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--expected-root",
        type=Path,
        help="Require imported packages to resolve below this isolated install directory.",
    )
    args = parser.parse_args(argv)

    installed_version = importlib.metadata.version("ryan-tools")
    metadata = importlib.metadata.metadata("ryan-tools")
    if metadata["Requires-Python"] != ">=3.11":
        msg = "Installed wheel does not declare the supported Python baseline."
        raise RuntimeError(msg)

    if args.expected_root is not None:
        expected_root = args.expected_root.resolve()
        for package, module_file in (
            ("culvert_solver", culvert_solver.__file__),
            ("run_hy8", run_hy8.__file__),
            ("ryan_library", ryan_library.__file__),
            ("vendor", vendor.__file__),
            ("vendor.simil", vendor_simil.__file__),
        ):
            require_installed_below(module_file, expected_root, package)

        _check_sibling_wheels(expected_root)
        _check_documented_workflows()
        _check_installed_import_isolation(expected_root)
        check_installed_rorb_readers(expected_root)

    resources = importlib.resources.files("ryan_library.resources")
    for relative_path in (
        "mcp/workflows.json",
        "qgis/tuflow/_1d_ccA_L.qml",
        "tuflow_templates/runs/empties.bat",
    ):
        if not resources.joinpath(relative_path).is_file():
            msg = f"Installed wheel is missing required resource {relative_path}."
            raise RuntimeError(msg)

    if sanitize_windows_filename('a<b>:c"d/e\\f|g?h*i') != "a_b__c_d_e_f_g_h_i":
        msg = "Installed ryan_library filename sanitization failed."
        raise RuntimeError(msg)
    geometry = culvert_solver.CircularGeometry(diameter=1.0)
    if abs(geometry.area(0.5) - geometry.area_full / 2.0) > 1e-12:
        msg = "Installed culvert_solver geometry calculation failed."
        raise RuntimeError(msg)
    if not hasattr(run_hy8, "UnitSystem"):
        msg = "Installed run_hy8 public API is incomplete."
        raise RuntimeError(msg)

    _check_installed_initialiser_resources()
    _check_installed_scripts()
    _check_installed_keyword_discovery()
    _check_installed_recipes()
    asyncio.run(_check_installed_overview_validation())
    _check_installed_wrapper_copy()
    if args.expected_root is not None:
        _check_installed_wrapper_behaviour(args.expected_root.resolve())
    _check_installed_script_help()
    _check_vendored_similarity()

    print(f"Installed-wheel smoke test passed for ryan-tools {installed_version}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
