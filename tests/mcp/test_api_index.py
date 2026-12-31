"""Exercise API discovery against wheel manifests without importing their packages."""

from __future__ import annotations

import json
import sys
from importlib.metadata import Distribution, PackageNotFoundError
from pathlib import Path
from typing import cast

import pytest

from ryan_library import api_index


@pytest.fixture
def wheel(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    metadata = tmp_path / "ryan_core-1.2.3.dist-info"
    metadata.mkdir()
    (metadata / "METADATA").write_text("Name: ryan-core\nVersion: 1.2.3\n", encoding="utf-8")
    (metadata / "WHEEL").write_text("Wheel-Version: 1.0\n", encoding="utf-8")

    def installed(name: str) -> Distribution:
        if name != "ryan-core":
            raise PackageNotFoundError(name)
        return Distribution.at(metadata)

    monkeypatch.setattr(api_index, "distribution", installed)
    monkeypatch.setattr(sys, "path", [str(tmp_path), *sys.path])
    monkeypatch.setattr(api_index, "_index", api_index._index.__wrapped__)  # pyright: ignore[reportPrivateUsage]
    return tmp_path


def _write_wheel(root: Path, sources: dict[str, str], *, extra_members: tuple[str, ...] = ()) -> None:
    for name, source in sources.items():
        file = root / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(source, encoding="utf-8")
    record = root / "ryan_core-1.2.3.dist-info" / "RECORD"
    record.write_text("".join(f"{name},,\n" for name in (*sources, *extra_members)), encoding="utf-8")


def test_static_exports_use_ast_and_wheel_manifest(wheel: Path) -> None:
    _write_wheel(
        wheel,
        {
            "ryan_core/__init__.py": """
from ._depth import depth as critical_depth
from .flow import Section
from outside import Hidden
__all__: list[str] = ["critical_depth", "Section", "Hidden"]
raise RuntimeError("Imports are out of scope")
""",
            "ryan_core/_depth.py": '''
def depth(x: float, /, y: float = pending(), *, g: float = 9.8) -> float:
    """Calculate the critical depth.

    The input is measured in metres.
    """
    raise AssertionError
''',
            "ryan_core/flow.py": '''
class Section:
    """Open channel section."""

    def __init__(self, width: float, /, *, roughness: float = 0.03) -> None:
        self.width = width

def _private_depth():
    """Unpublished critical depth."""

def undocumented_depth(): ...
''',
            "ryan_core/exclusions.py": '''
__all__ = ["exported"]
def omitted_depth():
    """Critical depth excluded by __all__."""

async def exported() -> int:
    """Documented critical depth."""
''',
            "outside.py": '''
class Hidden:
    """A documented critical depth outside the package."""
''',
        },
    )
    (wheel / "ryan_core/unlisted.py").write_text('def surprise():\n    """Critical depth."""\n', encoding="utf-8")
    first = api_index.search_api("critical depth", limit=1)
    assert first["total"] == 2
    assert first["next_offset"] == 1
    assert first["matches"] == [
        {
            "name": "ryan_core.critical_depth",
            "package": "ryan-core",
            "version": "1.2.3",
            "kind": "function",
            "signature": "(x: float, /, y: float=pending(), *, g: float=9.8) -> float",
            "summary": "Calculate the critical depth.",
        }
    ]
    second = api_index.search_api("critical depth", limit=1, offset=1)
    matches = cast("list[dict[str, object]]", second["matches"])
    assert [match["name"] for match in matches] == ["ryan_core.exclusions.exported"]
    assert second["next_offset"] is None

    assert api_index.describe_api("ryan_core.critical_depth")["docstring"] == (
        "Calculate the critical depth.\n\nThe input is measured in metres."
    )
    assert api_index.describe_api("ryan_core.Section")["signature"] == "(width: float, /, *, roughness: float=0.03)"
    assert "error" in api_index.describe_api("ryan_core._depth.depth")
    assert "error" in api_index.describe_api("ryan_core.Hidden")
    assert "error" in api_index.describe_api("ryan_core.exclusions.omitted_depth")
    assert "error" in api_index.describe_api("ryan_core.flow.undocumented_depth")
    assert json.loads(json.dumps(first)) == first


def test_source_containment_and_bounded_results(wheel: Path) -> None:
    docstring = "Documented " + "text " * 1000
    _write_wheel(
        wheel,
        {
            "ryan_core/__init__.py": f'def describe():\n    """{docstring}"""\n',
            "ryan_core/deep.py": 'def depth():\n    """' + "text " * (512 * 1024 // 5) + '"""\n',
            "outside.py": 'def surprise():\n    """Deliberately unlisted."""\n',
            "ryan_core/broken.py": "def this is invalid",
        },
        extra_members=("ryan_core/escape.py", "ryan_core/../outside.py"),
    )
    try:
        (wheel / "ryan_core/escape.py").symlink_to(wheel / "outside.py")
    except OSError:
        # Windows agents may lack symlink privileges. The traversal check still runs.
        pass
    assert api_index.search_api("deliberately")["matches"] == []
    result = api_index.describe_api("ryan_core.describe")
    assert len(str(result["summary"])) <= 240
    assert len(str(result["docstring"])) <= 4096
    assert str(result["docstring"]).endswith("…")
    assert "error" in api_index.describe_api("ryan_core.deep.depth")


def test_validation_and_missing_wheels(wheel: Path) -> None:
    assert "error" in api_index.search_api("...")
    assert "error" in api_index.search_api("depth" * 41)
    assert "error" in api_index.search_api("depth", limit=True)
    assert "error" in api_index.search_api("depth", limit=26)
    assert "error" in api_index.search_api("depth", offset=-1)
    assert "error" in api_index.describe_api("../unsafe.py")
    assert "error" in api_index.describe_api("/tmp/unsafe.py")
    assert api_index.search_api("depth")["matches"] == []
    (wheel / "ryan_core-1.2.3.dist-info" / "WHEEL").unlink()
    _write_wheel(wheel, {"ryan_core/__init__.py": 'def depth():\n    """A documented function."""\n'})
    assert api_index.search_api("depth")["matches"] == []


def test_task_search_reports_omissions_and_preserves_engineering_terms(wheel: Path) -> None:
    _write_wheel(
        wheel,
        {
            "ryan_core/__init__.py": '''
def rectangular_critical_depth():
    """Compute critical depth for a rectangular section."""

def cfs_to_cms():
    """Convert cubic feet per second into cubic metres per second."""
'''
        },
    )
    depth = api_index.search_api("calculate critical depth for a simple rectangular channel")
    assert depth["total"] == 1
    assert depth["omitted_terms"] == ["a", "calculate", "channel", "for", "simple"]
    flow = api_index.search_api("convert 35 cfs to cubic metres per second")
    assert flow["total"] == 1
    assert flow["omitted_terms"] == ["35", "convert", "to"]
    assert api_index.search_api("rectangular critical depth")["omitted_terms"] == []
    assert api_index.search_api("calculate submerged critical depth")["total"] == 0
    assert api_index.search_api("calculate critical depth 2020")["total"] == 0
