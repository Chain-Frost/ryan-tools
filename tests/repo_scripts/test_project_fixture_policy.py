"""Exercise source-only pytest and the integration fixture checks."""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.parametrize(
    ("options", "fixture", "code", "message"),
    [
        ((), False, 0, "1 passed"),
        ((), True, 1, "test_data/missing.csv"),
        (("--require-test-data",), False, 4, "test_data/expected_files.json"),
    ],
)
def test_project_fixture_checks_are_scoped_to_the_invocation(
    tmp_path: Path, options: tuple[str, ...], fixture: bool, code: int, message: str
) -> None:
    conftest = Path(__file__).absolute().parents[1] / "conftest.py"
    shutil.copy2(conftest, tmp_path / "conftest.py")
    test_source = (
        "def test_fixture(project_test_data):\n    project_test_data('missing.csv')\n"
        if fixture
        else "def test_source_only():\n    assert True\n"
    )
    (tmp_path / "test_example.py").write_text(test_source, encoding="utf-8")
    env = os.environ.copy()
    env.pop("PYTEST_ADDOPTS", None)
    env["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] = "1"
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", *options],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        check=False,
        text=True,
        timeout=30,
    )
    output = (result.stdout + result.stderr).replace("\\", "/")
    assert result.returncode == code, output
    assert message in output
