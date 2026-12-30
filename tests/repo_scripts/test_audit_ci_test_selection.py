"""Exercise the CI selection report without installing runtime dependencies."""

import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).absolute().parents[2] / "repo-scripts" / "audit_ci_test_selection.py"
WORKFLOW = """name: Test selection fixture
jobs:
  fast-checks:
    runs-on: ubuntu-latest
    steps:
      - name: Run helpers
        run: |
          checks=(tests/test_shared.py)
          if true; then
            checks+=(tests/test_optional.py)
          fi
          python -m pytest -q "${checks[@]}"
  posix-wrapper-security:
    runs-on: ubuntu-latest
    steps:
      - name: Run POSIX publication checks
        run: python -m pytest -q tests/test_shared.py -k overwrite
  hosted-test-versions:
    if: needs.fast-checks.result == 'success'
    runs-on: windows-latest
    steps:
      - name: Run hosted test boundary
        run: |
          $domains = @('tests/tuflow')
          $selection = $domains
          if ('${{ matrix.suite }}' -eq 'general') {
            $selection = @('tests') + @($domains | ForEach-Object { "--ignore=$_" })
          }
          python -m pytest @selection --require-test-data `
            --ignore=tests/test_optional.py `
            --ignore tests/native `
            -m "not gdal and not external" `
            --deselect=tests/test_shared.py::test_exception
      - name: Run library examples
        run: python -m pytest -q --doctest-modules ryan_library/one.py ryan_library/two.py
      - name: Select one native file
        if: matrix.suite == 'general'
        run: python -m pytest -q tests/native/test_profiling.py
"""


@pytest.fixture
def checkout(tmp_path: Path) -> Path:
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)  # noqa: S607
    return tmp_path


def _report(root: Path, source: str) -> subprocess.CompletedProcess[str]:
    workflow = root / ".github" / "workflows" / "ci.yml"
    workflow.parent.mkdir(parents=True)
    workflow.write_text(source, encoding="utf-8")
    return subprocess.run(
        [sys.executable, "-X", "utf8", str(SCRIPT), str(root)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )


def test_splits_hosted_paths_and_accounts_for_focused_owners(checkout: Path) -> None:
    for name in (
        "test_shared.py",
        "test_optional.py",
        "tuflow/test_domain.py",
        "tuflow_extra/test_general.py",
        "native/test_profiling.py",
        "native/test_manual.py",
    ):
        file = checkout / "tests" / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text("raise RuntimeError('audit must not import test files')", encoding="utf-8")

    result = _report(checkout, WORKFLOW)

    assert result.returncode == 0, result.stderr
    assert "Run hosted test boundary / tuflow [windows-latest] — 1 file" in result.stdout
    assert "Run hosted test boundary / general [windows-latest] — 2 files" in result.stdout
    assert "optional installer checks [ubuntu-latest] — 1 file" in result.stdout
    assert "Select one native file [windows-latest] — 1 file" in result.stdout
    assert "Run library examples [windows-latest] — 2 library doctest modules" in result.stdout
    assert "Item filters: -k overwrite" in result.stdout
    assert (
        "Item filters: -m not gdal and not external, --deselect tests/test_shared.py::test_exception" in result.stdout
    )
    assert "If: needs.fast-checks.result == 'success'" in result.stdout
    assert "If: matrix.suite == 'general'" in result.stdout
    assert "Unassigned files (1)\n  tests/native/test_manual.py" in result.stdout
    assert (
        "Files selected by multiple invocations (1)\n"
        "  tests/test_shared.py — fast-checks / Run helpers; "
        "posix-wrapper-security / Run POSIX publication checks; "
        "hosted-test-versions / Run hosted test boundary / general"
    ) in result.stdout


@pytest.mark.parametrize(
    ("original", "changed", "expected"),
    [
        ("$domains = @(", "$domain_paths = @(", "Could not read hosted suite definition"),
        ("python -m pytest @selection", "python -m pytest @unknown", "unsupported pytest selectors or options"),
    ],
)
def test_reports_unsupported_selection(checkout: Path, original: str, changed: str, expected: str) -> None:
    result = _report(checkout, WORKFLOW.replace(original, changed))

    assert result.returncode == 1
    assert expected in result.stderr


def test_live_workflow_assigns_every_file_and_keeps_hosted_suites_disjoint() -> None:
    """Catch omitted files and accidental duplication across the main shards in the real workflow."""
    result = subprocess.run(
        [sys.executable, "-X", "utf8", str(SCRIPT)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert "Unassigned files (0)" in result.stdout, result.stdout
    for suite in ("general", "tuflow"):
        assert f"Run hosted test boundary / {suite} [windows-latest]" in result.stdout
    for line in result.stdout.splitlines():
        assert not (" / general" in line and " / tuflow" in line), line
