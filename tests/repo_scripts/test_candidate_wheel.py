"""Check specialist archive provenance and consumer probe failures."""

import hashlib
import importlib.util
import json
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.fixture
def check_candidate() -> ModuleType:
    script = Path(__file__).absolute().parents[2] / "repo-scripts" / "migration" / "check_candidate.py"
    spec = importlib.util.spec_from_file_location("check_candidate", script)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_requires_exact_installed_archive(
    check_candidate: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    candidate = tmp_path / "candidate.whl"
    candidate.write_bytes(b"candidate")
    digest = hashlib.sha256(candidate.read_bytes()).hexdigest()
    installed = Mock()
    monkeypatch.setattr(check_candidate, "distribution", Mock(return_value=installed))
    installed.read_text.return_value = json.dumps({"archive_info": {"hashes": {"sha256": digest}}})
    assert check_candidate.verify_wheel("ryan-core", candidate) == digest
    installed.read_text.assert_called_once_with("direct_url.json")
    candidate.write_bytes(b"different build")
    with pytest.raises(RuntimeError, match="does not match"):
        check_candidate.verify_wheel("ryan-core", candidate)
    installed.read_text.return_value = None
    with pytest.raises(RuntimeError, match="does not match"):
        check_candidate.verify_wheel("ryan-core", candidate)


def test_secondary_probe_fails_when_statistic_changes(
    check_candidate: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entry = ModuleType("ryan_library")
    entry_path = tmp_path / "__init__.py"
    entry_path.touch()
    entry.__file__ = str(entry_path)
    installed = Mock(locate_file=Mock(return_value=entry_path))
    monkeypatch.setattr(check_candidate, "distribution", Mock(return_value=installed))
    monkeypatch.setattr(check_candidate, "import_module", Mock(return_value=entry))
    units = Mock(convert_value=Mock(side_effect=(1_250_000, 0.25)))
    summary = SimpleNamespace(value=8, index=0, count=2, excluded=1)
    ensemble = Mock(summarise_ensemble=Mock(return_value=summary))
    forwarded = Mock(side_effect=(units, ensemble))
    monkeypatch.setattr(check_candidate, "forwarded", forwarded)

    message = r"ryan-core via ryan_library\.functions\.ensemble_statistics.*weighted median"
    with pytest.raises(RuntimeError, match=message):
        check_candidate.check_consumer("ryan-core")
    assert forwarded.call_count == 2
