"""Focused tests for transactional wheel versioning and promotion."""

from __future__ import annotations

import datetime as dt
import importlib.util
import tomllib
import zipfile
from pathlib import Path
from types import ModuleType

import pytest
from packaging.requirements import Requirement

PROJECT_ROOT: Path = Path(__file__).resolve().parents[1]


def _load_script(name: str) -> ModuleType:
    """Load one repository script whose parent directory is not importable."""
    path: Path = PROJECT_ROOT / "repo-scripts" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        msg = f"Could not load {path}."
        raise RuntimeError(msg)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


build_library = _load_script("build_library")
verify_wheel = _load_script("verify_wheel")


def test_calendar_version_increments_same_day() -> None:
    assert build_library.next_calendar_version("26.9.13.1", dt.date(2026, 9, 13)) == "26.9.13.2"


def test_calendar_version_resets_revision_on_new_day() -> None:
    assert build_library.next_calendar_version("26.9.12.7", dt.date(2026, 9, 13)) == "26.9.13.1"


def test_calendar_version_rejects_clock_before_current_release() -> None:
    with pytest.raises(ValueError, match="refusing a version regression"):
        build_library.next_calendar_version("26.9.13.1", dt.date(2026, 9, 12))


@pytest.mark.parametrize("version", ["26.09.13.1", "2026.9.13.1", "26.2.30.1", "26.9.13.0"])
def test_calendar_version_rejects_invalid_or_non_normalized_values(version: str) -> None:
    with pytest.raises(ValueError, match=r"normalized|must be in range|day is out of range for month"):
        build_library.parse_calendar_version(version)


def test_explicit_version_must_move_forward() -> None:
    assert build_library.validate_explicit_version("26.9.13.1", "26.9.13.4") == "26.9.13.4"
    with pytest.raises(ValueError, match="must be newer"):
        build_library.validate_explicit_version("26.9.13.1", "26.9.13.1")


def test_replace_project_version_changes_only_project_section(tmp_path: Path) -> None:
    project = tmp_path / "pyproject.toml"
    project.write_text(
        '[project]\nname = "example"\nversion = "26.9.13.1"\n\n[tool.example]\nversion = "keep"\n',
        encoding="utf-8",
    )

    previous = build_library.replace_project_version(project, "26.9.13.2")

    assert previous == "26.9.13.1"
    assert 'version = "26.9.13.2"' in project.read_text(encoding="utf-8")
    assert 'version = "keep"' in project.read_text(encoding="utf-8")


def _prepare_project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path, str]:
    """Create and configure a minimal package workspace for a builder test."""
    project = tmp_path / "pyproject.toml"
    original = '[project]\nname = "ryan-tools"\nversion = "26.9.13.1"\n'
    project.write_text(original, encoding="utf-8")
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    monkeypatch.setattr(build_library, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(build_library, "PROJECT_PATH", project)
    monkeypatch.setattr(build_library, "DIST_DIR", dist_dir)
    return project, dist_dir, original


def test_failed_build_restores_version_and_retains_wheel(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    project, dist_dir, original = _prepare_project(tmp_path, monkeypatch)
    previous_wheel = dist_dir / "ryan_tools-26.9.13.1-py3-none-any.whl"
    previous_wheel.write_bytes(b"previous wheel")

    def failed_build(_output_dir: Path) -> int:
        return 17

    monkeypatch.setattr(build_library, "_run_build", failed_build)

    status = build_library.main(["--skip-pip"], today=dt.date(2026, 9, 13))

    assert status == 17
    assert project.read_text(encoding="utf-8") == original
    assert previous_wheel.read_bytes() == b"previous wheel"


def test_failed_verification_restores_version_and_retains_wheel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project, dist_dir, original = _prepare_project(tmp_path, monkeypatch)
    previous_wheel = dist_dir / "ryan_tools-26.9.13.1-py3-none-any.whl"
    previous_wheel.write_bytes(b"previous wheel")

    def successful_build(output_dir: Path) -> int:
        (output_dir / "ryan_tools-26.9.13.2-py3-none-any.whl").write_bytes(b"candidate")
        return 0

    def failed_verification(_wheel: Path) -> int:
        return 19

    monkeypatch.setattr(build_library, "_run_build", successful_build)
    monkeypatch.setattr(build_library, "_run_verification", failed_verification)

    status = build_library.main(["--skip-pip"], today=dt.date(2026, 9, 13))

    assert status == 19
    assert project.read_text(encoding="utf-8") == original
    assert previous_wheel.read_bytes() == b"previous wheel"


def test_no_bump_builds_current_version_without_changing_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project, dist_dir, original = _prepare_project(tmp_path, monkeypatch)

    def successful_build(output_dir: Path) -> int:
        (output_dir / "ryan_tools-26.9.13.1-py3-none-any.whl").write_bytes(b"candidate")
        return 0

    def successful_verification(_wheel: Path) -> int:
        return 0

    monkeypatch.setattr(build_library, "_run_build", successful_build)
    monkeypatch.setattr(build_library, "_run_verification", successful_verification)

    status = build_library.main(["--no-bump", "--skip-pip"])

    assert status == 0
    assert project.read_text(encoding="utf-8") == original
    assert (dist_dir / "ryan_tools-26.9.13.1-py3-none-any.whl").read_bytes() == b"candidate"


def test_promote_wheel_keeps_only_new_project_distribution(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    (dist_dir / "ryan_tools-26.9.13.1-py3-none-any.whl").write_bytes(b"old")
    (dist_dir / "ryan_tools-26.9.13.1.tar.gz").write_bytes(b"old source")
    unrelated = dist_dir / "other_package-1-py3-none-any.whl"
    unrelated.write_bytes(b"unrelated")
    staged = tmp_path / "ryan_tools-26.9.13.2-py3-none-any.whl"
    staged.write_bytes(b"new")
    monkeypatch.setattr(build_library, "DIST_DIR", dist_dir)

    promoted = build_library.promote_wheel(staged)

    assert promoted.read_bytes() == b"new"
    assert [path.name for path in dist_dir.glob("ryan_tools-*")] == [promoted.name]
    assert unrelated.read_bytes() == b"unrelated"


def test_retained_wheel_must_match_project_version(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    (dist_dir / "ryan_tools-26.9.13.1-py3-none-any.whl").write_bytes(b"stale")
    monkeypatch.setattr(verify_wheel, "DIST_DIR", dist_dir)

    with pytest.raises(ValueError, match=r"does not match project version 26\.9\.13\.2"):
        verify_wheel.retained_wheel("26.9.13.2")


def test_exactly_one_retained_project_wheel_is_required(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    (dist_dir / "ryan_tools-26.9.13.1-py3-none-any.whl").write_bytes(b"old")
    (dist_dir / "ryan_tools-26.9.13.2-py3-none-any.whl").write_bytes(b"current")
    monkeypatch.setattr(verify_wheel, "DIST_DIR", dist_dir)

    with pytest.raises(ValueError, match="exactly one retained project wheel under dist/, found 2"):
        verify_wheel.retained_wheel("26.9.13.2")


def test_wheel_resource_verification_normalizes_text_newlines(tmp_path: Path) -> None:
    source_directory = tmp_path / "source"
    source_directory.mkdir()
    source = source_directory / "script.bat"
    source.write_bytes(b"@echo off\r\necho hello\r\n")
    wheel = tmp_path / "example.whl"

    with zipfile.ZipFile(wheel, "w") as archive:
        archive.writestr("package/resources/script.bat", b"@echo off\necho hello\n")

    with zipfile.ZipFile(wheel) as archive:
        verify_wheel._verify_source_files(
            archive,
            set(archive.namelist()),
            source_directory=source_directory,
            archive_directory="package/resources",
            suffixes=(".bat",),
        )


def test_wheel_script_verification_preserves_non_utf8_bytes(tmp_path: Path) -> None:
    source_directory = tmp_path / "source"
    source_directory.mkdir()
    content = b"legacy \xa2\r\n"
    (source_directory / "legacy.gms").write_bytes(content)
    wheel = tmp_path / "example.whl"
    with zipfile.ZipFile(wheel, "w") as archive:
        archive.writestr("ryan-scripts/legacy.gms", content)
    with zipfile.ZipFile(wheel) as archive:
        verify_wheel._verify_source_files(
            archive,
            set(archive.namelist()),
            source_directory=source_directory,
            archive_directory="ryan-scripts",
            suffixes=(".gms",),
            normalize_text=False,
        )


def test_removed_script_aliases_are_not_exposed() -> None:
    """Deprecated script aliases and their package must be absent."""
    import ryan_library

    for alias in (
        "tuflow_culverts_merge",
        "tuflow_culverts_timeseries",
        "tuflow_logsummary",
        "tuflow_results_styling",
        "pomm_combine",
        "closure_durations",
    ):
        assert not hasattr(ryan_library, alias), f"Removed alias still present: {alias}"
    assert importlib.util.find_spec("ryan_library.scripts") is None


def test_removed_legacy_modules_and_pomm_helpers_are_absent() -> None:
    """Retired compatibility APIs are not present in newly built installs."""
    from ryan_library.functions import wrapper_utils

    for module in (
        "ryan_library.functions.gdal.gdal_environment",
        "ryan_library.functions.gdal.gdal_runners",
        "ryan_library.functions.data_processing",
    ):
        assert importlib.util.find_spec(module) is None, f"Legacy module still importable: {module}"
    for name in ("PeakReportExporter", "PommPeakWrapperDefaults", "run_pomm_peak_report_wrapper"):
        assert not hasattr(wrapper_utils, name), f"Legacy POMM API still exposed: {name}"
    assert hasattr(wrapper_utils, "CommonWrapperOptions")  # Supported wrapper API remains available.


def test_wheel_script_allowlist_rejects_extra_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    scripts = tmp_path / "ryan-scripts"
    scripts.mkdir()
    (scripts / "culvert.py").write_bytes(b"maintained")
    catalog = tmp_path / "ryan_library" / "resources" / "mcp"
    catalog.mkdir(parents=True)
    (catalog / "installed_scripts.json").write_text(
        '{"schema_version":1,"installed_files":["culvert.py"]}', encoding="utf-8"
    )
    monkeypatch.setattr(verify_wheel, "PROJECT_ROOT", tmp_path)
    wheel = tmp_path / "test.whl"
    with zipfile.ZipFile(wheel, "w") as archive:
        archive.writestr("ryan-scripts/culvert.py", b"maintained")
        archive.writestr("ryan-scripts/unsorted-python/legacy.py", b"unreviewed")
    with zipfile.ZipFile(wheel) as archive, pytest.raises(ValueError, match="unexpected"):
        verify_wheel._verify_script_allowlist(archive, set(archive.namelist()))


def test_wheel_script_allowlist_checks_bytes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    scripts = tmp_path / "ryan-scripts"
    scripts.mkdir()
    (scripts / "culvert.py").write_bytes(b"maintained")
    catalog = tmp_path / "ryan_library" / "resources" / "mcp"
    catalog.mkdir(parents=True)
    (catalog / "installed_scripts.json").write_text(
        '{"schema_version":1,"installed_files":["culvert.py"]}', encoding="utf-8"
    )
    monkeypatch.setattr(verify_wheel, "PROJECT_ROOT", tmp_path)
    wheel = tmp_path / "test.whl"
    with zipfile.ZipFile(wheel, "w") as archive:
        archive.writestr("ryan-scripts/culvert.py", b"stale")
    with zipfile.ZipFile(wheel) as archive, pytest.raises(ValueError, match="differs from repository"):
        verify_wheel._verify_script_allowlist(archive, set(archive.namelist()))


def test_specialist_smoke_requirements_match_runtime_minimums() -> None:
    """Keep fresh installs and isolated CI resolution on the same compatible versions."""
    smoke = PROJECT_ROOT / "repo-scripts" / "migration" / "smoke-siblings.txt"
    entries = [
        Requirement(line)
        for line in smoke.read_text(encoding="utf-8").splitlines()
        if line and not line.startswith("#")
    ]
    project = tomllib.loads((PROJECT_ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    runtime = {requirement.name: requirement for requirement in map(Requirement, project["dependencies"])}
    assert {entry.name for entry in entries} == {
        "ryan-core",
        "ryan-hydrology",
        "ryan-crossings",
        "ryan-spatial",
        "ryan-tuflow",
    }
    for entry in entries:
        dependency = runtime[entry.name]
        assert dependency.extras == {"full"}
        assert [spec.operator for spec in dependency.specifier] == [">="]
        assert entry.specifier == dependency.specifier
