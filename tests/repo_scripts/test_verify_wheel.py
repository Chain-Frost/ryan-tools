"""Verify the complete wheel Python inventory, including the TUFLOW runner."""

import importlib.util
from pathlib import Path
from types import ModuleType
from zipfile import ZipFile

import pytest


@pytest.fixture
def verifier(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    script = Path(__file__).absolute().parents[2] / "repo-scripts" / "verify_wheel.py"
    spec = importlib.util.spec_from_file_location("verify_wheel", script)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "PROJECT_ROOT", tmp_path)
    return module


@pytest.mark.parametrize(
    ("scenario", "expected_error"),
    [
        ("exact", None),
        ("missing_processor", r"missing=.*POMMProcessor\.py"),
        ("changed_class", r"differs.*column_definitions\.py"),
        ("unexpected_trial", r"unexpected=.*review_flood_waves\.py"),
        ("unexpected_root", r"unexpected=.*surprise\.py"),
    ],
)
def test_python_inventory_rejects_missing_changed_or_unexpected_modules(
    verifier: ModuleType, tmp_path: Path, scenario: str, expected_error: str | None
) -> None:
    processor = "ryan_library/processors/tuflow/other_processors/POMMProcessor.py"
    definitions = "ryan_library/classes/column_definitions.py"
    runner = "model_management/run_tuflow_simulations.py"
    runner_source = tmp_path / "ryan-scripts" / "TUFLOW-python" / runner
    vendored = "vendor/simil/simil.py"
    for path in (tmp_path / processor, tmp_path / definitions, runner_source, tmp_path / vendored):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"# module\n")
    members: dict[str, bytes] = dict.fromkeys((processor, definitions, runner, vendored), b"# module\n")
    if scenario == "missing_processor":
        del members[processor]
    elif scenario == "changed_class":
        members[definitions] = b"# changed\n"
    elif scenario == "unexpected_trial":
        members["po_and_timeseries/review_flood_waves.py"] = b"# trial\n"
    elif scenario == "unexpected_root":
        members["surprise.py"] = b"# unexpected\n"

    wheel = tmp_path / "test.whl"
    with ZipFile(wheel, "w") as archive:
        for name, content in members.items():
            archive.writestr(name, content)
    with ZipFile(wheel) as archive:
        if expected_error is None:
            verifier._verify_python_files(archive, set(archive.namelist()), {runner: runner_source})
        else:
            with pytest.raises(ValueError, match=expected_error):
                verifier._verify_python_files(archive, set(archive.namelist()), {runner: runner_source})
