"""Check that a published replacement cannot stand in for the specialist candidate."""

import hashlib
import importlib.util
import json
from pathlib import Path
from unittest.mock import Mock

import pytest


def test_requires_exact_installed_archive(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    script = Path(__file__).absolute().parents[2] / "repo-scripts" / "migration" / "check_candidate.py"
    spec = importlib.util.spec_from_file_location("check_candidate", script)
    assert spec is not None
    assert spec.loader is not None
    check_candidate = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(check_candidate)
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
