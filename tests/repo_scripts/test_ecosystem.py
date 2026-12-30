"""Keep installed distribution evidence and legacy import ownership distinct."""

import json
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


def test_reader_messages_stay_out_of_json(
    ecosystem: ModuleType, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def noisy_reader(route: str) -> dict[str, str]:
        print("reader diagnostic")
        return {"route": route}

    monkeypatch.setattr(ecosystem, "check_installation", noisy_reader)
    monkeypatch.setattr(sys, "argv", ["check_ecosystem.py", "repository"])
    ecosystem.main()
    captured = capsys.readouterr()
    assert json.loads(captured.out) == {"route": "repository"}
    assert "reader diagnostic" in captured.err


def test_preflight_rejects_a_failure_attributed_to_the_wrong_run(
    ecosystem: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    def misattributed(root: Path, report: Path) -> tuple[int, list[tuple[str, str, str, str]]]:
        assert (root / "runs.txt").read_text(encoding="utf-8").splitlines() == [
            "-s1 DEV model.tcf",
            "-s1 EXG model.tcf",
        ]
        assert (root / "DEV.csv").read_text(encoding="utf-8").startswith("Time,Flow")
        if report.name == "valid.csv":
            return 0, []
        assert (root / "EXG.csv").read_text(encoding="utf-8").startswith("Time,Other")
        return 1, [("1", "-s1 DEV", "csv_header", "EXG.csv")]

    monkeypatch.setattr(ecosystem, "_run_preflight", misattributed)
    with pytest.raises(RuntimeError, match="Unexpected installed preflight"):
        ecosystem.check_batch_validation()
