"""Exercise offline discovery without executing recipes or importing their targets."""

import json
from importlib.metadata import PackageNotFoundError
from pathlib import Path
from typing import Any

import pytest

from ryan_library import capabilities
from ryan_library.cli.catalogue import main


def _install(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    class Wheel:
        version = "1.2.3"

        def locate_file(self, path: str) -> Path:
            return tmp_path / path

    def installed(name: str) -> Wheel:
        if name == "ryan-spatial":
            raise PackageNotFoundError(name)
        return Wheel()

    monkeypatch.setattr(capabilities, "distribution", installed)
    root = tmp_path / "ryan_core"
    root.mkdir()
    path = root / "capabilities.json"
    record = {
        "id": "units.convert_value",
        "title": "Convert discharge",
        "module": "ryan_core.unavailable",
        "function": "convert_value",
        "keywords": ["engineering units"],
        "requires": [],
        "native": False,
        "inputs": {"value": "Flow in cfs"},
        "result": {"return": "Flow in m³/s"},
        "limits": "Compatible units only",
        "example": "raise RuntimeError('never execute')",
        "expected": "3.540 m³/s",
    }
    path.write_text(json.dumps([record]), encoding="utf-8")
    return path


def test_discovery(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    _install(tmp_path, monkeypatch)
    key = "units.convert_value"
    assert main(["search", "ENGINEERING", "discharge", "--json"]) == 0
    matches = json.loads(capsys.readouterr().out)["capabilities"]["matches"]
    assert matches[0]["id"] == key
    assert matches[0]["scope"] == "api"
    assert matches[0]["version"] == "1.2.3"
    assert "example" not in matches[0]
    assert main(["describe", key, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["inputs"] == {"value": "Flow in cfs"}
    assert main(["guide", key]) == 0
    assert "never execute" in capsys.readouterr().out
    assert capabilities.describe_result(key)["result"] == {"return": "Flow in m³/s"}
    assert main(["packages", "--json"]) == 0
    assert len(json.loads(capsys.readouterr().out)["warnings"]) == 5
    assert main(["capabilities", "unknown"]) == 0
    assert json.loads(capsys.readouterr().out)["total"] == 0


@pytest.mark.parametrize("data", ["{", "[]", "[{}]", "0" * 262_145])
def test_invalid_catalogue(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, data: str) -> None:
    path = _install(tmp_path, monkeypatch)
    path.write_text(data, encoding="utf-8")
    assert capabilities.search_capabilities()["total"] == 0
    assert "error" in capabilities.get_example("units.convert_value")


def test_duplicate_and_bounds(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _install(tmp_path, monkeypatch)
    path.write_text(json.dumps(json.loads(path.read_text(encoding="utf-8")) * 2), encoding="utf-8")
    assert "error" in capabilities.describe_capability("units.convert_value")
    assert "error" in capabilities.search_capabilities(limit=26)
    assert "error" in capabilities.search_capabilities("a" * 257)


@pytest.mark.parametrize(("query", "limit"), [(None, 1), (42, 1), ("flow", True), ("flow", 1.5)])
def test_direct_invalid_search(query: Any, limit: Any) -> None:
    assert "error" in capabilities.search_capabilities(query, limit)
