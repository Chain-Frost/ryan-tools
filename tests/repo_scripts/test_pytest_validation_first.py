"""Check the shared pytest plugin against a real, isolated collection."""

import os
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.parametrize(
    ("options", "expected"),
    [
        ([], "ABCD"),
        (["-p", "pytest_validation_first"], "CDAB"),
        (["-p", "pytest_validation_first", "--maxfail=1"], "C"),
    ],
)
def test_validation_order_and_failure_limit(tmp_path: Path, options: list[str], expected: str) -> None:
    """Prioritise one module, preserving in-module order and the rest of the suite."""
    for module, pair in (("test_a", "AB"), ("test_z", "CD")):
        tests = "".join(
            f"def test_{letter}():\n"
            "    with open('seen', 'a', encoding='ascii') as stream:\n"
            f"        stream.write('{letter}')\n"
            f"    assert '{letter}' not in 'AC'\n"
            for letter in pair
        )
        (tmp_path / f"{module}.py").write_text(tests, encoding="utf-8")
    env = {
        **os.environ,
        "PYTHONPATH": str(Path(__file__).resolve().parents[2] / "repo-scripts"),
        "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
        "PYTEST_ADDOPTS": "",
        "VALIDATION_FIRST": "test_z.py",
    }
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", *options],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1, result.stdout + result.stderr
    assert (tmp_path / "seen").read_text(encoding="ascii") == expected
