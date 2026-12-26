"""Compare registered status and dates with participating Markdown work records."""

from __future__ import annotations

import argparse
import re
from datetime import date
from pathlib import Path

DEFAULT_REGISTER = Path(__file__).absolute().parents[1] / "docs/work/README.md"
CHECK_MARKER = "<!-- check-work-register -->"
CHECK_FIELDS = ("Status", "Updated", "Next review")
RECORD_LINK = re.compile(r"\[[^\]]+\]\(([\w-]+(?:/[\w-]+)*\.md)\)")
REGISTER_SECTIONS = {"## Open work", "## Closed work"}


def _table_cells(line: str) -> list[str]:
    if line.startswith("|") and line.endswith("|"):
        return [cell.strip() for cell in re.split(r"(?<!\\)\|", line[1:-1])]
    return []


def _is_iso_date(value: str) -> bool:
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def _date_issues(updated: str, next_review: str, *, closed: bool) -> list[str]:
    issues: list[str] = []
    if not _is_iso_date(updated):
        issues.append("Updated must be a YYYY-MM-DD date")
    if closed and next_review != "—":
        issues.append("closed work must use '—' for Next review")
    elif not closed and not _is_iso_date(next_review):
        issues.append("Next review must be a YYYY-MM-DD date")
    return issues


def _record_issues(record_text: str, values: tuple[str, str, str], *, closed: bool) -> list[str]:
    issues: list[str] = []
    summary: dict[str, str] = {}
    for line in record_text.splitlines():
        if line.startswith("## "):
            break
        cells = _table_cells(line)
        if len(cells) == 2 and cells[0] in CHECK_FIELDS:
            name, value = cells
            if name in summary:
                issues.append(f"duplicate {name} in record summary")
            summary[name] = value

    for name, registered in zip(CHECK_FIELDS, values, strict=True):
        recorded = summary.get(name)
        if not recorded:
            issues.append(f"missing {name} in record summary")
        elif recorded != registered:
            issues.append(f"{name} differs: register has {registered!r}, record has {recorded!r}")

    issues.extend(_date_issues(values[1], values[2], closed=closed))
    return issues


def check_register(register: Path) -> list[str]:
    """Return discrepancies for locally linked, opted-in records."""
    issues: list[str] = []
    section = ""
    for line_number, line in enumerate(register.read_text(encoding="utf-8").splitlines(), start=1):
        if line.startswith("## "):
            section = line
        if section not in REGISTER_SECTIONS:
            continue

        cells = _table_cells(line)
        if not cells or (link := RECORD_LINK.fullmatch(cells[0])) is None:
            continue
        relative = Path(link[1])
        record = register.parent / relative
        prefix = f"{register}:{line_number}: {relative.as_posix()}"
        # Read work-directory records only. A linked file or directory must not redirect the check elsewhere.
        if any((register.parent / part).is_symlink() for part in (*reversed(relative.parents), relative)):
            issues.append(f"{prefix}: use a direct work-record path")
            continue
        try:
            record_text = record.read_text(encoding="utf-8")
        except OSError as error:
            issues.append(f"{prefix}: {error}")
            continue
        if CHECK_MARKER not in record_text.splitlines():
            continue
        if len(cells) != 6:
            issues.append(f"{prefix}: expected six register columns")
            continue
        differences = _record_issues(record_text, (cells[1], cells[3], cells[4]), closed=section == "## Closed work")
        issues.extend(f"{prefix}: {difference}" for difference in differences)
    return issues


def main() -> int:
    """Print work-register discrepancies and return a process exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("register", nargs="?", type=Path, default=DEFAULT_REGISTER, help="Markdown work register")
    args = parser.parse_args()
    register: Path = args.register
    try:
        issues = check_register(register)
    except (OSError, UnicodeError) as error:
        issues = [f"{register}: {error}"]
    for issue in issues:
        print(issue)
    if issues:
        return 1
    print("Work register status and dates agree with participating records.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
