"""Keep installed distribution evidence and legacy import ownership distinct."""

import sys
from importlib import import_module
from pathlib import Path
from types import ModuleType

import pytest


@pytest.fixture
def ecosystem(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    scripts = Path(__file__).absolute().parents[2] / "repo-scripts" / "migration"
    monkeypatch.setattr(sys, "path", [str(scripts), *sys.path])
    return import_module("check_ecosystem")


def test_owner_inventory(ecosystem: ModuleType, tmp_path: Path) -> None:
    source = ecosystem.SCRIPTS / "migration" / "compatibility-map.tsv"
    counts = ecosystem.ownership(source)
    assert counts.keys() == ecosystem.PROBES.keys()
    assert sum(counts.values()) == len(source.read_text(encoding="utf-8").splitlines()) - 1
    bad = tmp_path / "map.tsv"
    header = "legacy_path\ttarget_module\n"
    row = "old.py\tryan_unknown.module\n"
    bad.write_text(header + row, encoding="utf-8")
    with pytest.raises(ValueError, match="ryan-unknown"):
        ecosystem.ownership(bad)
    bad.write_text(header + row * 2, encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate legacy path"):
        ecosystem.ownership(bad)


def test_exchange_dependencies_keep_markers(ecosystem: ModuleType) -> None:
    requirements = ["numpy", "Ryan_Core[full]>=1", 'run-hy8>=1; extra == "external-validation"', "unrelated-ryan-core"]
    expected = ["Ryan_Core[full]>=1", 'run-hy8>=1; extra == "external-validation"']
    assert ecosystem.engineering_requirements(requirements) == expected
