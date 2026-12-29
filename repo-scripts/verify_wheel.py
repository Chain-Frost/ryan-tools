"""Verify the current ryan-tools wheel and its owned package contents."""

from __future__ import annotations

import argparse
import configparser
import hashlib
import json
import re
import tomllib
import zipfile
from pathlib import Path
from typing import cast

PROJECT_ROOT: Path = Path(__file__).absolute().parents[1]
DIST_DIR: Path = PROJECT_ROOT / "dist"
DISTRIBUTION_PREFIX: str = "ryan_tools-"
RESOURCE_ROOT: str = "ryan_library/resources/"


def _project_metadata() -> tuple[str, str, str, str]:
    """Read authoritative name, version, licence and Python requirement metadata."""
    with (PROJECT_ROOT / "pyproject.toml").open("rb") as pyproject_file:
        data: dict[str, object] = tomllib.load(pyproject_file)
    project_data = data.get("project")
    if not isinstance(project_data, dict):
        msg = "pyproject.toml has no [project] table."
        raise ValueError(msg)
    project = cast("dict[str, object]", project_data)
    fields: list[str] = []
    for key in ("name", "version", "license", "requires-python"):
        value = project.get(key)
        if not isinstance(value, str) or not value:
            msg = f"pyproject.toml has no nonempty project {key!r}."
            raise ValueError(msg)
        fields.append(value)
    return fields[0], fields[1], fields[2], fields[3]


def _normalized(content: bytes) -> bytes:
    """Normalize UTF-8 text newlines for archive comparisons."""
    return content.decode("utf-8").replace("\r\n", "\n").encode("utf-8")


def _single_name(names: set[str], suffix: str) -> str:
    """Return one archive member ending in suffix or fail explicitly."""
    matches = sorted(name for name in names if name.endswith(suffix))
    if len(matches) != 1:
        msg = f"Expected one *{suffix} member, found {len(matches)}."
        raise ValueError(msg)
    return matches[0]


def _metadata_field(metadata: str, field: str) -> tuple[str, ...]:
    """Return all values for one core-metadata field."""
    prefix = f"{field}: "
    return tuple(line.removeprefix(prefix) for line in metadata.splitlines() if line.startswith(prefix))


def _verify_source_files(
    archive: zipfile.ZipFile,
    names: set[str],
    *,
    source_directory: Path,
    archive_directory: str,
    suffixes: tuple[str, ...],
    normalize_text: bool = True,
) -> None:
    """Require selected repository resources to be present and byte-identical."""
    source_files = sorted(
        path
        for path in source_directory.rglob("*")
        if path.is_file() and (path.name == ".gitignore" or path.suffix.casefold() in suffixes)
    )
    if not source_files:
        msg = f"No required source resources found under {source_directory}."
        raise ValueError(msg)
    expected_names = {f"{archive_directory}/{path.relative_to(source_directory).as_posix()}" for path in source_files}
    actual_names = {
        name
        for name in names
        if name.startswith(f"{archive_directory}/")
        and (Path(name).name == ".gitignore" or Path(name).suffix.casefold() in suffixes)
    }
    if actual_names != expected_names:
        missing = sorted(expected_names - actual_names)
        unexpected = sorted(actual_names - expected_names)
        msg = f"Packaged resource set differs for {archive_directory}; missing={missing}, unexpected={unexpected}"
        raise ValueError(msg)
    for source_file in source_files:
        archive_name = f"{archive_directory}/{source_file.relative_to(source_directory).as_posix()}"
        archived = archive.read(archive_name)
        source = source_file.read_bytes()
        if normalize_text:
            archived, source = _normalized(archived), _normalized(source)
        if archived != source:
            msg = f"Packaged resource differs from repository source: {archive_name}"
            raise ValueError(msg)


def _verify_script_allowlist(archive: zipfile.ZipFile, names: set[str]) -> dict[str, Path]:
    """Verify staged scripts and return the source files of supported import targets."""
    manifest = PROJECT_ROOT / "ryan_library" / "resources" / "mcp" / "installed_scripts.json"
    raw_policy: object = json.loads(manifest.read_text(encoding="utf-8"))
    if not isinstance(raw_policy, dict):
        msg = "Invalid installed_scripts.json manifest."
        raise ValueError(msg)
    policy = cast("dict[str, object]", raw_policy)
    raw_files: object = policy.get("installed_files")
    files = cast("list[object]", raw_files) if isinstance(raw_files, list) else []
    if (
        policy.get("schema_version") != 1
        or not files
        or not all(isinstance(item, str) for item in files)
        or len(files) != len(set(files))
    ):
        msg = "Invalid installed_scripts.json manifest."
        raise ValueError(msg)
    expected: set[str] = set()
    for relative in cast("list[str]", files):
        path = Path(relative)
        if path.is_absolute() or not path.parts or ".." in path.parts:
            msg = f"Unsafe installed script: {relative}"
            raise ValueError(msg)
        source = PROJECT_ROOT / "ryan-scripts" / path
        if not source.is_file() or source.is_symlink():
            msg = f"Missing or symlinked source script: {source}"
            raise ValueError(msg)
        expected.add(f"ryan-scripts/{path.as_posix()}")

    actual = {name for name in names if name.startswith("ryan-scripts/") and not name.endswith("/")}
    if actual != expected:
        missing = sorted(expected - actual)
        unexpected = sorted(actual - expected)
        msg = f"Wheel script allowlist mismatch: missing={missing}, unexpected={unexpected}"
        raise ValueError(msg)
    for name in sorted(expected):
        if archive.read(name) != (PROJECT_ROOT / name).read_bytes():
            msg = f"Packaged script differs from repository source: {name}"
            raise ValueError(msg)

    return _importable_script_sources(policy.get("importable_tuflow_files"), expected)


def _importable_script_sources(raw_imports: object, installed: set[str]) -> dict[str, Path]:
    """Map reviewed script paths to their separate installed import paths."""
    imports = cast("list[object]", raw_imports) if isinstance(raw_imports, list) else []
    if not imports or not all(isinstance(item, str) for item in imports) or len(imports) != len(set(imports)):
        msg = "Invalid importable_tuflow_files in installed_scripts.json."
        raise ValueError(msg)
    importable: dict[str, Path] = {}
    for relative in cast("list[str]", imports):
        source = f"ryan-scripts/{relative}"
        if source not in installed or not relative.startswith("TUFLOW-python/") or not relative.endswith(".py"):
            msg = f"Importable TUFLOW script is outside the reviewed Python allowlist: {relative}"
            raise ValueError(msg)
        importable[relative.removeprefix("TUFLOW-python/")] = PROJECT_ROOT / source
    return importable


def _verify_python_files(archive: zipfile.ZipFile, names: set[str], importable_scripts: dict[str, Path]) -> None:
    """Require the exact Python inventory and contents outside the verified script tree."""
    expected = {
        path.relative_to(PROJECT_ROOT).as_posix(): path
        for package in ("ryan_library", "vendor")
        for path in (PROJECT_ROOT / package).rglob("*.py")
        if path.is_file()
    }
    expected.update(importable_scripts)
    actual = {name for name in names if name.lower().endswith(".py") and not name.startswith("ryan-scripts/")}
    if actual != expected.keys():
        missing = sorted(expected.keys() - actual)
        unexpected = sorted(actual - expected.keys())
        msg = f"Wheel Python inventory mismatch: missing={missing}, unexpected={unexpected}"
        raise ValueError(msg)
    for name in sorted(expected):
        if archive.read(name) != expected[name].read_bytes():
            msg = f"Packaged Python module differs from repository source: {name}"
            raise ValueError(msg)


def _verify_external_dependencies(metadata: str, names: set[str]) -> None:
    """Check declared third-party requirements and separately published engines."""
    declared_dependencies = _metadata_field(metadata, "Requires-Dist")
    for distribution in ("run-hy8", "ryan-culverts", "pyrorb", "scipy", "bottleneck"):
        normalized = distribution.replace("-", "_")
        if not any(
            re.split(r"[<>=!~; @\[]", requirement, maxsplit=1)[0].strip().lower().replace("-", "_") == normalized
            for requirement in declared_dependencies
        ):
            msg = f"Wheel is missing the {distribution} external dependency."
            raise ValueError(msg)
    pyrorb_requirements = [
        requirement
        for requirement in declared_dependencies
        if re.split(r"[<>=!~; @\[]", requirement, maxsplit=1)[0].strip().lower() == "pyrorb"
    ]
    if pyrorb_requirements != ["pyrorb"]:
        msg = "Wheel must declare one unconstrained PyRORB dependency."
        raise ValueError(msg)
    if any(name.casefold().endswith(".whl") for name in names):
        msg = "ryan-tools wheel must not bundle dependency wheels."
        raise ValueError(msg)
    for foreign_prefix in ("run_hy8/", "culvert_solver/", "pyrorb/", "runoff_routing/"):
        if any(name.startswith(foreign_prefix) for name in names):
            msg = f"Wheel unexpectedly bundles upstream package {foreign_prefix}."
            raise ValueError(msg)


def _verify_tuflow_runner(archive: zipfile.ZipFile, names: set[str]) -> None:
    """Require both supported installed runner entry paths."""
    module = "model_management.run_tuflow_simulations"
    entry_points = configparser.ConfigParser(interpolation=None)
    entry_points.optionxform = lambda optionstr: optionstr
    entry_points.read_string(archive.read(_single_name(names, ".dist-info/entry_points.txt")).decode("utf-8"))
    if (
        f"{module.replace('.', '/')}.py" not in names
        or "model_management/__init__.py" not in names
        or entry_points.get("console_scripts", "tuflow-runner", fallback=None) != f"{module}:cli"
    ):
        msg = "Wheel is missing the supported tuflow-runner console or module entry point."
        raise ValueError(msg)


def _verify_wheel(
    wheel: Path,
    *,
    project_name: str,
    version: str,
    licence: str,
    requires_python: str,
    repository_license: bytes,
) -> None:
    """Verify metadata, licensing, bundled packages, typed markers and resources."""
    with zipfile.ZipFile(wheel) as archive:
        members = archive.namelist()
        names = set(members)
        if len(names) != len(members):
            msg = "Wheel contains duplicate archive members."
            raise ValueError(msg)
        metadata_name = _single_name(names, ".dist-info/METADATA")
        license_name = _single_name(names, ".dist-info/licenses/LICENSE")
        metadata = archive.read(metadata_name).decode("utf-8")
        expected_fields = {
            "Name": project_name,
            "Version": version,
            "License-Expression": licence,
            "License-File": "LICENSE",
            "Requires-Python": requires_python,
        }
        for field, expected in expected_fields.items():
            if _metadata_field(metadata, field) != (expected,):
                msg = f"Wheel {field} metadata does not match pyproject.toml."
                raise ValueError(msg)
        if _normalized(archive.read(license_name)) != repository_license:
            msg = "Wheel LICENSE differs from the repository LICENSE."
            raise ValueError(msg)

        required_members = {
            "ryan_library/__init__.py",
            "ryan_library/py.typed",
            "vendor/__init__.py",
            "vendor/README.md",
            "vendor/simil/__init__.py",
            "vendor/simil/simil.py",
            "vendor/simil/LICENSE",
            "vendor/simil/README.md",
            "vendor/PyHMA/__init__.py",
            "vendor/PyHMA/LICENSE",
            "vendor/PyHMA/README.md",
            "ryan_library/resources/mcp/gdal_cli_tools.json",
            "ryan_library/resources/mcp/workflows.json",
        }
        _verify_external_dependencies(metadata, names)

        missing_members = sorted(required_members - names)
        if missing_members:
            msg = f"Wheel is missing required package members: {missing_members}"
            raise ValueError(msg)

        forbidden_prefixes = (
            "ryan_library/scripts/",  # removed early on 2026-10-18
            "ryan_library/functions/gdal/gdal_environment.py",
            "ryan_library/functions/gdal/gdal_runners.py",
            "ryan_library/functions/data_processing.py",
            "ryan_functions/",
            "docs/",
            "excel-resources/",
            "qgis-resources/",
            "repo-scripts/",
            "tests/",
        )
        forbidden_members = sorted(
            name
            for name in names
            if name.startswith(forbidden_prefixes) or "/__pycache__/" in name or name.endswith((".pyc", ".pyo"))
        )
        if forbidden_members:
            msg = f"Wheel contains development or generated inputs: {forbidden_members[:10]}"
            raise ValueError(msg)

        _verify_source_files(
            archive,
            names,
            source_directory=PROJECT_ROOT / "vendor",
            archive_directory="vendor",
            suffixes=("", ".md"),
        )

        for table in ("agrd05b_figure_3_17.csv", "rock_classes.csv"):
            member = f"ryan_library/functions/data/{table}"
            if member not in names or archive.read(member) != (PROJECT_ROOT / member).read_bytes():
                msg = f"Missing or changed rock lookup table: {member}"
                raise ValueError(msg)
        importable_scripts = _verify_script_allowlist(archive, names)
        _verify_python_files(archive, names, importable_scripts)
        _verify_tuflow_runner(archive, names)

        _verify_source_files(
            archive,
            names,
            source_directory=PROJECT_ROOT / "ryan_library" / "classes",
            archive_directory="ryan_library/classes",
            suffixes=(".json",),
        )
        _verify_source_files(
            archive,
            names,
            source_directory=PROJECT_ROOT / "ryan_library" / "resources" / "mcp",
            archive_directory=f"{RESOURCE_ROOT}mcp".rstrip("/"),
            suffixes=(".json", ".md"),
        )
        _verify_source_files(
            archive,
            names,
            source_directory=PROJECT_ROOT / "ryan_library" / "resources" / "tuflow_templates",
            archive_directory=f"{RESOURCE_ROOT}tuflow_templates".rstrip("/"),
            suffixes=(".bat", ".csv", ".tbc", ".tef", ".tgc", ".trd", ".tsoilf"),
        )
        _verify_source_files(
            archive,
            names,
            source_directory=PROJECT_ROOT / "qgis-resources" / "styles" / "TUFLOW",
            archive_directory=f"{RESOURCE_ROOT}qgis/tuflow".rstrip("/"),
            suffixes=(".qml",),
        )


def _sha256(path: Path) -> str:
    """Return a lowercase SHA-256 artifact digest."""
    digest = hashlib.sha256()
    with path.open("rb") as artifact_file:
        for block in iter(lambda: artifact_file.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def retained_wheel(version: str) -> Path:
    """Return the sole retained project wheel when it matches the project version."""
    wheels = sorted(DIST_DIR.glob(f"{DISTRIBUTION_PREFIX}*.whl"))
    if len(wheels) != 1:
        msg = f"Expected exactly one retained project wheel under dist/, found {len(wheels)}."
        raise ValueError(msg)
    wheel = wheels[0]
    expected_name = f"{DISTRIBUTION_PREFIX}{version}-py3-none-any.whl"
    if wheel.name != expected_name:
        msg = f"Retained wheel {wheel.name} does not match project version {version}."
        raise ValueError(msg)
    return wheel


def main(argv: list[str] | None = None) -> int:
    """Verify a selected wheel and print its reproducibility identifier."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "wheel",
        nargs="?",
        type=Path,
        help="Specific staged wheel to verify; defaults to the current wheel under dist/.",
    )
    args = parser.parse_args(argv)
    project_name, version, licence, requires_python = _project_metadata()
    expected_name = f"{DISTRIBUTION_PREFIX}{version}-py3-none-any.whl"
    wheel = args.wheel.absolute() if args.wheel is not None else retained_wheel(version)
    if not wheel.is_file():
        msg = "Build the current wheel first."
        raise FileNotFoundError(msg)
    if wheel.name != expected_name:
        msg = f"Expected wheel named {expected_name}, found {wheel.name}."
        raise ValueError(msg)
    repository_license = _normalized((PROJECT_ROOT / "LICENSE").read_bytes())
    _verify_wheel(
        wheel,
        project_name=project_name,
        version=version,
        licence=licence,
        requires_python=requires_python,
        repository_license=repository_license,
    )
    print(f"Verified: {wheel.name} ({wheel.stat().st_size} bytes, sha256={_sha256(wheel)})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
