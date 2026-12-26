"""Exercise work-register comparisons with source-only Markdown fixtures."""

import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).absolute().parents[2] / "repo-scripts" / "check_work_register.py"
RECORD = """# Work front

<!-- check-work-register -->

| Field | Value |
| --- | --- |
| Status | Active |
| Updated | 2026-12-23 |
| Next review | 2027-01-06 |

## Progress

| Status | Historical value |
"""
ROW = "| [Work front](nested/README.md) | Active | Unassigned | 2026-12-23 | 2027-01-06 | Review evidence. |"


def _check(
    root: Path, row: str, *, record: str = RECORD, section: str = "Open work"
) -> subprocess.CompletedProcess[str]:
    nested = root / "nested"
    nested.mkdir()
    (nested / "README.md").write_text(record, encoding="utf-8")
    register = root / "README.md"
    register.write_text(
        f"# Register\n\n## {section}\n\n{row}\n"
        "| [Roadmap](../roadmap.md) | Deferred | Unassigned | 2000-01-01 | 2000-01-15 | Pending. |\n",
        encoding="utf-8",
    )
    return subprocess.run(
        [sys.executable, "-X", "utf8", str(SCRIPT), str(register)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )


def test_accepts_matching_fields_for_nested_record(tmp_path: Path) -> None:
    result = _check(tmp_path, ROW.replace("Review evidence.", r"Review evidence for `A \| B`."))
    assert result.returncode == 0, result.stdout


@pytest.mark.parametrize(
    ("old", "new", "field"),
    [
        ("Active", "Blocked", "Status"),
        ("2026-12-23", "2026-12-22", "Updated"),
        ("2027-01-06", "2027-01-07", "Next review"),
    ],
)
def test_rejects_conflicting_fields(tmp_path: Path, old: str, new: str, field: str) -> None:
    result = _check(tmp_path, ROW.replace(old, new))
    assert result.returncode == 1
    assert f"nested/README.md: {field} differs" in result.stdout


def test_rejects_impossible_date_even_when_fields_match(tmp_path: Path) -> None:
    result = _check(
        tmp_path, ROW.replace("2027-01-06", "2027-02-30"), record=RECORD.replace("2027-01-06", "2027-02-30")
    )
    assert result.returncode == 1
    assert "Next review must be a YYYY-MM-DD date" in result.stdout


def test_requires_separate_summary_fields(tmp_path: Path) -> None:
    result = _check(tmp_path, ROW, record=RECORD.replace("| Updated | 2026-12-23 |\n", ""))
    assert result.returncode == 1
    assert "missing Updated in record summary" in result.stdout


def test_closed_row_requires_no_review_date(tmp_path: Path) -> None:
    result = _check(tmp_path, ROW, section="Closed work")
    assert result.returncode == 1
    assert "closed work must use '—' for Next review" in result.stdout


def test_accepts_closed_record_without_review_date(tmp_path: Path) -> None:
    record = RECORD.replace("Active", "Complete").replace("2027-01-06", "—")
    row = ROW.replace("Active", "Complete").replace("2027-01-06", "—")
    result = _check(tmp_path, row, record=record, section="Closed work")
    assert result.returncode == 0, result.stdout


def test_ignores_unmarked_legacy_record(tmp_path: Path) -> None:
    result = _check(
        tmp_path, ROW.replace("Active", "Blocked"), record=RECORD.replace("<!-- check-work-register -->", "")
    )
    assert result.returncode == 0, result.stdout


def test_repository_register_matches_participating_records() -> None:
    subprocess.run([sys.executable, "-X", "utf8", str(SCRIPT)], check=True)
