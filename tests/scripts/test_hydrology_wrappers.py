"""Run copied scripts outside the checkout with the installed distribution."""

import argparse
import hashlib
import json
import os
import runpy
import shutil
import subprocess
import sys
from collections.abc import Callable
from importlib.util import find_spec
from pathlib import Path
from typing import cast

import pytest

ROOT = Path(__file__).absolute().parents[2]
SCRIPTS = ROOT / "ryan-scripts" / "hydrology-python"
FIXTURE = ROOT / "tests" / "fixtures" / "regional-integration" / "catchments.csv"


def invoke(tmp_path: Path, script: str, *args: str, expected: int = 0) -> str:
    copied = tmp_path / f"{script}.py"
    shutil.copyfile(SCRIPTS / copied.name, copied)
    result = subprocess.run(
        [sys.executable, str(copied), "--no-pause", *args],
        cwd=tmp_path.parent,
        env={**os.environ, "PYTHONPATH": os.environ.get("REGIONAL_TEST_IMPORT_ROOT", str(ROOT)), "PYTHONUTF8": "1"},
        check=False,
        capture_output=True,
        text=True,
        timeout=60,
        stdin=subprocess.DEVNULL,
    )
    assert result.returncode == expected, (result.stdout, result.stderr)
    return result.stdout


@pytest.mark.parametrize(
    "script",
    ["run_regional_hydrology", "calculate_regional_flows", "characterise_catchments", "export_regional_flow_report"],
)
def test_copied_wrapper(tmp_path: Path, script: str) -> None:
    assert "--working-directory" in invoke(tmp_path, script, "--help")
    assert (
        "ryan-tools" in invoke(tmp_path, script, "--working-directory", str(tmp_path / "missing"), expected=1).lower()
    )
    invoke(tmp_path, script, "--bad-option", expected=2)


def test_run_and_reexport(tmp_path: Path) -> None:
    project = tmp_path / "project with spaces"
    project.mkdir()
    shutil.copyfile(FIXTURE, project / "inputs.csv")
    invoke(tmp_path, "calculate_regional_flows", "--working-directory", str(project), "--inputs", "inputs.csv")
    invoke(tmp_path, "export_regional_flow_report", "--working-directory", str(project))
    report = project / "excel" / "regional_flow_report.xlsx"
    original = report.read_bytes()
    invoke(tmp_path, "export_regional_flow_report", "--working-directory", str(project), expected=1)
    assert original
    assert report.read_bytes() == original
    config = {
        "schema": "regional-project-v1",
        "project_id": "copied",
        "output_dir": "results",
        "reviewed_catchments": {
            "path": "inputs.csv",
            "sha256": hashlib.sha256(FIXTURE.read_bytes()).hexdigest(),
            "review_evidence": "Synthetic example only",
        },
        "reviewed_rffe": None,
        "rffp_comparison": True,
        "requested_method_families": ["pilbara", "rffe"],
    }
    (project / "study.json").write_text(json.dumps(config), encoding="utf-8")
    invoke(tmp_path, "run_regional_hydrology", "--config", str(project / "study.json"))
    manifest = json.loads((project / "results" / "integration_manifest.json").read_text(encoding="utf-8"))
    spec = find_spec("ryan_hydrology.functions.hydrology.regional_methods")
    assert spec is not None
    assert spec.origin is not None
    implementation = Path(spec.origin)
    assert manifest["component_source_hashes"]["ryan_library.functions.hydrology.regional_methods"] == {
        implementation.name: hashlib.sha256(implementation.read_bytes()).hexdigest()
    }
    assert manifest["engineering_status"] == "REVIEW_ONLY_NO_DESIGN_ACCEPTANCE"
    assert list((project / "results" / "excel").glob("*.xlsx")) == [
        project / "results" / "excel" / "regional_hydrology_consolidated.xlsx"
    ]


def test_native_review_boundary(tmp_path: Path) -> None:
    invoke(tmp_path, "characterise_catchments", "--native-config", "project.json", expected=1)
    invoke(
        tmp_path,
        "characterise_catchments",
        "--native-config",
        "project.json",
        "--bridge",
        "bridge.py",
        "--include-held",
        expected=1,
    )
    assert not (tmp_path / "geometry").exists()


def test_native_grass_replay(tmp_path: Path) -> None:
    """Exercise real routing on artificial terrain when a GRASS executable is available."""

    executable = os.environ.get("REGIONAL_GRASS")
    if not executable or not os.environ.get("REGIONAL_BRIDGE_DIR"):
        pytest.skip("Set REGIONAL_GRASS and REGIONAL_BRIDGE_DIR to exercise local GRASS routing on synthetic terrain")
    bridge = Path(os.environ["REGIONAL_BRIDGE_DIR"])
    fixture = tmp_path / "fixture"
    subprocess.run([sys.executable, str(bridge / "make_fixture.py"), str(fixture)], check=True)
    config = fixture / "config.json"
    data = json.loads(config.read_text(encoding="utf-8"))
    del data["synthetic_fixture"]
    del data["fixture_direction"]
    del data["fixture_accumulation"]
    data.update(grass_executable=executable, synthetic_data=True)
    config.write_text(json.dumps(data), encoding="utf-8")
    invoke(
        tmp_path, "characterise_catchments", "--native-config", str(config), "--bridge", str(bridge / "native_run.py")
    )
    directory = tmp_path / "geometry"
    receipt = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    assert receipt["routing"] == "GRASS r.watershed -s"
    assert receipt["synthetic_data"]
    assert len(receipt["installed_sources"]["git_blobs"]) == 5
    assert len(receipt["dem_priority_high_to_low"]) == 2
    assert len(receipt["details"]) == 2
    assert (directory / "characteristics.csv").read_text(encoding="utf-8").count("REVIEW_REQUIRED") == 2
    assert (directory / "review_template.csv").is_file()
    invoke(
        tmp_path,
        "characterise_catchments",
        "--native-config",
        str(config),
        "--bridge",
        str(bridge / "native_run.py"),
        expected=1,
    )


def test_native_wrapper_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Both paths are editable in a copied wrapper and individually overridable."""
    wrapper = runpy.run_path(str(SCRIPTS / "characterise_catchments.py"))
    parse = cast(Callable[[], argparse.Namespace], wrapper["_arguments"])
    monkeypatch.setattr(sys, "argv", ["characterise_catchments.py"])
    assert parse().native_config is None
    assert parse().bridge is None
    settings = cast(dict[str, object], parse.__globals__)
    monkeypatch.setitem(settings, "NATIVE_CONFIG", Path("study.json"))
    monkeypatch.setitem(settings, "BRIDGE", Path("native_run.py"))
    defaults = parse()
    assert (defaults.native_config, defaults.bridge) == (Path("study.json"), Path("native_run.py"))
    assert defaults.output is None
    assert defaults.review is None
    monkeypatch.setattr(sys, "argv", ["script", "--native-config", "other.json", "--bridge", "other.py"])
    options = parse()
    assert (options.native_config, options.bridge) == (Path("other.json"), Path("other.py"))
