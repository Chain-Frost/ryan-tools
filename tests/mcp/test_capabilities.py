"""Exercise offline discovery without executing recipes or importing their targets."""

import json
from importlib.metadata import PackageNotFoundError
from pathlib import Path
from typing import Any, cast

import pytest

from ryan_library import capabilities
from ryan_library.cli.catalogue import main


def _install(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    class Wheel:
        version = "1.2.3"

        def locate_file(self, path: str) -> Path:
            return tmp_path / path

    def installed(name: str) -> Wheel:
        if name in {"ryan-spatial", "pyromb", "pyrorb", "ffa-toolkit", "pmp-toolkit", "ryan-culverts", "run-hy8"}:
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
    details = json.loads(capsys.readouterr().out)
    assert details["inputs"] == {"value": "Flow in cfs"}
    assert details["qualification"] == {
        axis: {"status": "unknown", "scope": None, "references": []}
        for axis in ("source_reference", "numerical_regression", "independent_comparison", "native_comparison")
    }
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


def test_application_import_roots_and_pagination(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    path = _install(tmp_path, monkeypatch)
    (record,) = json.loads(path.read_text(encoding="utf-8"))
    providers = {
        "pmp-toolkit": ("pmp_toolkit", "gsdm.calculate_manual", "api"),
        "pyrorb": ("pyrorb", "rorb.calculate_storm", "api"),
        "pyromb": ("pyromb", "rorb.author_route_catg", "recipe"),
        "ffa-toolkit": ("ffa_toolkit", "flood_frequency.fit_gumbel_annual_maxima", "recipe"),
    }
    original = capabilities.distribution

    def installed(name: str) -> Any:
        return original("ryan-core" if name in providers else name)

    monkeypatch.setattr(capabilities, "distribution", installed)
    for root, key, scope in providers.values():
        folder = tmp_path / root
        folder.mkdir()
        entry = {**record, "id": key, "module": f"{root}.not_imported", "scope": scope}
        (folder / "capabilities.json").write_text(json.dumps([entry]), encoding="utf-8")
    for package, (_, key, scope) in providers.items():
        details = capabilities.describe_capability(key)
        assert details["package"] == package
        assert details["scope"] == scope
    first = capabilities.search_capabilities(limit=2)
    assert first["next_offset"] == 2
    assert main(["capabilities", "--offset", "2", "--json"]) == 0
    last = json.loads(capsys.readouterr().out)
    assert last["next_offset"] is None
    assert len({row["id"] for row in [*cast("list[dict[str, str]]", first["matches"]), *last["matches"]]}) == 5
    assert "error" in capabilities.search_capabilities(offset=-1)
    assert "error" in capabilities.search_capabilities(offset=True)


def test_unavailable_prerequisites(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _install(tmp_path, monkeypatch)
    (record,) = json.loads(path.read_text(encoding="utf-8"))
    record["requires"] = ["pmp-toolkit[models]", "ffa-toolkit (ffa CLI)", "ryan-culverts", "run-hy8"]
    path.write_text(json.dumps([record]), encoding="utf-8")
    assert capabilities.get_example(record["id"])["missing_packages"] == [
        "ffa-toolkit",
        "pmp-toolkit",
        "run-hy8",
        "ryan-culverts",
    ]


def test_published_qualification(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _install(tmp_path, monkeypatch)
    (record,) = json.loads(path.read_text(encoding="utf-8"))
    published = {
        "independent_comparison": {
            "status": "not_applicable",
            "scope": "This example only reads a unit label.",
            "references": ["docs/units.md"],
        },
        "numerical_regression": {
            "status": "supported",
            "scope": "Synthetic compatible discharge units",
            "references": ["tests/test_units.py"],
        },
        "native_comparison": {
            "status": "not_supported",
            "scope": "Comparison with a particular native result",
            "references": ["docs/qualification.md#native-comparison"],
        },
    }
    record["qualification"] = published
    path.write_text(json.dumps([record]), encoding="utf-8")
    details = capabilities.describe_capability(record["id"])
    result = capabilities.describe_result(record["id"])
    expected: dict[str, object] = {
        **published,
        "source_reference": {"status": "unknown", "scope": None, "references": []},
    }
    assert details["qualification"] == result["qualification"] == expected
    assert result["result"] == {"return": "Flow in m³/s"}
    assert "qualification" not in capabilities.get_example(record["id"])


@pytest.mark.parametrize(
    "malformed",
    [
        None,
        {"native_comparison": True},
        {"numerical_regression": {"status": "supported", "scope": "Synthetic cases", "references": []}},
        {"native_comparison": {"status": "not_supported", "scope": " ", "references": ["report.md"]}},
        {"native_comparison": {"status": "not_applicable", "scope": "Metadata only"}},
        {"native_comparison": {"status": "not_applicable", "references": ["docs/parser.md"]}},
        {"other": {"status": "unknown"}},
    ],
)
def test_invalid_qualification_retains_discovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, malformed: object
) -> None:
    path = _install(tmp_path, monkeypatch)
    (record,) = json.loads(path.read_text(encoding="utf-8"))
    record["qualification"] = malformed
    path.write_text(json.dumps([record]), encoding="utf-8")
    details = capabilities.describe_capability(record["id"])
    qualification = cast("dict[str, dict[str, object]]", details["qualification"])
    assert all(item["status"] == "unknown" for item in qualification.values())
    assert "qualification_warning" in details
    assert capabilities.search_capabilities()["total"] == 1


def test_hydraulic_provider_catalogues(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _install(tmp_path, monkeypatch)
    (record,) = json.loads(path.read_text(encoding="utf-8"))
    providers = {"ryan-culverts": ("culvert_solver", "culvert.solve"), "run-hy8": ("run_hy8", "hy8.run")}
    original = capabilities.distribution

    def installed(name: str) -> Any:
        return original("ryan-core" if name in providers else name)

    monkeypatch.setattr(capabilities, "distribution", installed)
    packages = cast("list[dict[str, object]]", capabilities.list_packages()["packages"])
    for status in packages:
        if status["package"] in providers:
            assert status["version"] == "1.2.3"
            assert status["count"] == 0
            assert status["status"] == "no_catalogue"
            assert "warning" not in status

    for root, key in providers.values():
        folder = tmp_path / root
        folder.mkdir()
        entry = {**record, "id": key, "module": f"{root}.not_imported"}
        (folder / "capabilities.json").write_text(json.dumps([entry]), encoding="utf-8")
    for package, (_, key) in providers.items():
        assert capabilities.describe_capability(key)["package"] == package


def test_provider_version_warning_survives_discovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    path = _install(tmp_path, monkeypatch)
    record = json.loads(path.read_text(encoding="utf-8"))
    record[0]["requires"] = ["ryan-core>=2", "ryan-hydrology>=1", "pyrorb>=26.11.30.1"]
    path.write_text(json.dumps(record), encoding="utf-8")
    key = "units.convert_value"
    details = capabilities.describe_capability(key)
    assert details["missing_packages"] == ["pyrorb"]
    assert details["version_warnings"] == [
        "Requires ryan-core>=2. Found 1.2.3.",
        "Check requirement separately: pyrorb>=26.11.30.1.",
    ]
    assert capabilities.get_example(key)["version_warnings"] == details["version_warnings"]
    assert main(["guide", key]) == 0
    assert "Requires ryan-core>=2. Found 1.2.3." in capsys.readouterr().out


@pytest.mark.parametrize(
    ("query", "keyword"),
    [
        ("calculate culvert headwater", "culvert headwater"),
        ("size a culvert", "culvert sizing"),
        ("convert cfs to m3/s", "convert cfs m³/s"),
        ("100-year return period", "ARI"),
        ("avoid double counting climate change", "double counting climate"),
        ("failed simulation", "failed run"),
    ],
)
def test_task_language(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, query: str, keyword: str) -> None:
    path = _install(tmp_path, monkeypatch)
    (record,) = json.loads(path.read_text(encoding="utf-8"))
    target = {**record, "id": "demo.target", "keywords": [keyword]}
    other = {**record, "keywords": ["calculate critical depth", "box culvert"], "expected": "headwater"}
    path.write_text(json.dumps([other, target]), encoding="utf-8")
    matches = cast("list[dict[str, str]]", capabilities.search_capabilities(query)["matches"])
    assert matches[0]["id"] == "demo.target"
    assert capabilities.search_capabilities(query + " 98765")["total"] == 0


def test_exchange_evidence_from_manifest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = _install(tmp_path, monkeypatch).parent.parent
    manifest = Path(__file__).resolve().parents[2] / "examples" / "engineering" / "recipes.json"
    folder = root / "ryan_library"
    folder.mkdir()
    (folder / "capabilities.json").write_bytes(manifest.read_bytes())
    for recipe in json.loads(manifest.read_text(encoding="utf-8")):
        details = capabilities.describe_result(recipe["id"])
        assert "qualification_warning" not in details
        axes = cast("dict[str, dict[str, object]]", details["qualification"])
        assert axes["source_reference"]["status"] == "supported"
        if recipe["id"] == "rainfall.datapack_inventory":
            assert axes["numerical_regression"]["status"] == "not_applicable"
            assert axes["native_comparison"]["status"] == "not_applicable"
            assert axes["independent_comparison"]["status"] == "unknown"
