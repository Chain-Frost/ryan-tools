"""Setuptools entry point and wheel resource staging."""

# pyright: reportMissingModuleSource=false
# Setuptools can be installed only in the isolated build environment.

import json
import shutil
from functools import cached_property
from pathlib import Path
from typing import cast

from setuptools import setup
from setuptools.command.build_py import build_py

PROJECT_ROOT = Path(__file__).absolute().parent
SCRIPTS_SOURCE = PROJECT_ROOT / "ryan-scripts"


class _BuildPyWithQgisStyles(build_py):
    """Stage QGIS styles and the standalone script tree in the wheel."""

    @cached_property
    def _script_policy(self) -> tuple[tuple[str, ...], frozenset[str]]:
        manifest = PROJECT_ROOT / "ryan_library" / "resources" / "mcp" / "installed_scripts.json"
        raw_policy: object = json.loads(manifest.read_text(encoding="utf-8"))
        if not isinstance(raw_policy, dict):
            msg = f"Invalid installed script manifest: {manifest}"
            raise RuntimeError(msg)
        policy = cast("dict[str, object]", raw_policy)

        def entries(key: str) -> tuple[str, ...]:
            raw: object = policy.get(key)
            values = cast("list[object]", raw) if isinstance(raw, list) else []
            if not values or not all(isinstance(item, str) for item in values) or len(values) != len(set(values)):
                msg = f"Duplicate or invalid {key!r} in {manifest}"
                raise RuntimeError(msg)
            return tuple(cast("list[str]", values))

        installed = entries("installed_files")
        importable = frozenset(entries("importable_tuflow_files"))
        if policy.get("schema_version") != 1 or not importable <= set(installed):
            msg = f"Invalid installed script manifest: {manifest}"
            raise RuntimeError(msg)
        return installed, importable

    def find_package_modules(self, package: str, package_dir: str) -> list[tuple[str, str, str]]:
        """Retain only explicitly selected modules in the console script's package."""
        modules = cast(
            "list[tuple[str, str, str]]",
            super().find_package_modules(package, package_dir),  # pyright: ignore[reportUnknownMemberType]
        )
        if package != "model_management":
            return modules
        _, importable = self._script_policy
        selected = [
            module
            for module in modules
            if Path(module[2]).absolute().relative_to(SCRIPTS_SOURCE).as_posix() in importable
        ]
        if len(selected) != len(importable):
            msg = "An importable TUFLOW script is missing from the model_management package."
            raise RuntimeError(msg)
        return selected

    def _stage_recipes(self) -> None:
        """Bundle the maintained, allowlisted examples as text for offline discovery."""
        source = PROJECT_ROOT / "examples" / "engineering"
        manifest = source / "recipes.json"
        recipes: list[dict[str, object]] = json.loads(manifest.read_text(encoding="utf-8"))
        for recipe in recipes:
            name = str(recipe["example"])
            path = source / name
            if path.parent != source or path.suffix != ".py" or path.is_symlink():
                msg = f"Invalid engineering example: {name}"
                raise ValueError(msg)
            recipe["example"] = path.read_text(encoding="utf-8")
            if "fixture" in recipe:
                fixture = source / str(recipe.pop("fixture"))
                if fixture.parent != source or fixture.suffix != ".csv" or fixture.is_symlink():
                    msg = f"Invalid engineering fixture: {fixture}"
                    raise ValueError(msg)
                recipe["fixtures"] = {fixture.name: fixture.read_text(encoding="utf-8")}
        target = Path(self.build_lib) / "ryan_library" / "capabilities.json"
        target.write_text(json.dumps(recipes), encoding="utf-8")

    def run(self) -> None:
        """Build Python modules, then stage QML files from the resource submodule."""
        super().run()
        self._stage_recipes()

        source_dir: Path = PROJECT_ROOT / "qgis-resources" / "styles" / "TUFLOW"
        qml_files: list[Path] = sorted(source_dir.glob("*.qml"))
        if not qml_files:
            message: str = (
                f"No TUFLOW QML styles found at {source_dir}. "
                "Initialize the qgis-resources submodule before building the wheel."
            )
            raise RuntimeError(message)

        target_dir: Path = Path(self.build_lib) / "ryan_library" / "resources" / "qgis" / "tuflow"
        target_dir.mkdir(parents=True, exist_ok=True)
        for qml_file in qml_files:
            shutil.copy2(src=qml_file, dst=target_dir / qml_file.name)

        entries, _ = self._script_policy
        # A previous build may have staged additional scripts. Remove only the
        # build output copy, never the authoritative source tree.
        target_root = Path(self.build_lib) / "ryan-scripts"
        if target_root.exists():
            shutil.rmtree(target_root)
        for item in entries:
            relative = Path(item)
            if relative.is_absolute() or not relative.parts or ".." in relative.parts:
                msg = f"Unsafe installed script manifest path: {item}"
                raise RuntimeError(msg)
            source = SCRIPTS_SOURCE / relative
            if not source.is_file() or source.is_symlink():
                msg = f"Missing or symlinked installed script: {source}"
                raise RuntimeError(msg)
            destination = target_root / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, destination)


if __name__ == "__main__":
    setup(cmdclass={"build_py": _BuildPyWithQgisStyles})
