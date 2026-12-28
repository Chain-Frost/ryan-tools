"""Validate the active work register and opted-in local evidence records."""

from __future__ import annotations

import argparse
import re
from datetime import date
from pathlib import Path

DEFAULT_REGISTER = Path(__file__).absolute().parents[1] / "docs/work/README.md"
CHECK_MARKER = "<!-- check-work-register -->"
CHECK_FIELDS = ("Status", "Updated", "Next review")
RECORD_LINK = re.compile(r"\[[^\]]+\]\(([\w-]+(?:/[\w-]+)*\.md)\)")
REGISTER_SECTION = "## Open work"
PRIMARY_LINK = re.compile(r"\[[^\]]+\]\(([^)]+)\)")


def _table_cells(line: str) -> list[str]:
    if line.startswith("|") and line.endswith("|"):
        return [cell.strip() for cell in re.split(r"(?<!\\)\|", line[1:-1])]
    return []


def _is_iso_date(value: str) -> bool:
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def _date_issues(updated: str, next_review: str) -> list[str]:
    issues: list[str] = []
    if not _is_iso_date(updated):
        issues.append("Updated must be a YYYY-MM-DD date")
    if not _is_iso_date(next_review):
        issues.append("Next review must be a YYYY-MM-DD date")
    elif _is_iso_date(updated) and next_review < updated:
        issues.append("Next review must not precede Updated")
    return issues


def _record_issues(record_text: str, values: tuple[str, str, str]) -> list[str]:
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

    return issues


def _linked_record_issues(register: Path, cells: list[str]) -> list[str]:
    # Issue links and documents outside the work directory need no duplicate summary.
    if (link := RECORD_LINK.fullmatch(cells[0])) is None:
        return []
    relative = Path(link[1])
    record = register.parent / relative
    # Read work-directory records only. A linked file or directory must not redirect the check elsewhere.
    if any((register.parent / part).is_symlink() for part in (*reversed(relative.parents), relative)):
        return [f"{relative.as_posix()}: use a direct work-record path"]
    try:
        record_text = record.read_text(encoding="utf-8")
    except OSError as error:
        return [f"{relative.as_posix()}: {error}"]
    if CHECK_MARKER not in record_text.splitlines():
        return []
    differences = _record_issues(record_text, (cells[1], cells[3], cells[4]))
    return [f"{relative.as_posix()}: {difference}" for difference in differences]


def _row_issues(register: Path, cells: list[str], seen: set[str]) -> list[str]:
    if len(cells) != 6 or not all(cells) or (primary := PRIMARY_LINK.fullmatch(cells[0])) is None:
        return ["expected six nonempty columns with a linked work front"]
    issues: list[str] = []
    target = primary[1]
    if target in seen:
        issues.append(f"duplicate work front {target}")
    seen.add(target)
    if cells[1].lower().startswith(("complete", "cancelled", "canceled")):
        issues.append("retire completed or cancelled work")
    issues.extend(_date_issues(cells[3], cells[4]))
    issues.extend(_linked_record_issues(register, cells))
    return issues


def check_register(register: Path) -> list[str]:
    """Validate every active row; compare fields for opted-in local records only."""
    issues: list[str] = []
    section = ""
    seen: set[str] = set()
    found_open = False
    for line_number, line in enumerate(register.read_text(encoding="utf-8").splitlines(), start=1):
        prefix = f"{register}:{line_number}"
        if line.startswith("## "):
            section = line
            if section == "## Closed work":
                issues.append(f"{prefix}: retire completed rows instead of maintaining a closed section")
            found_open |= section == REGISTER_SECTION
        if section != REGISTER_SECTION:
            continue
        cells = _table_cells(line)
        if not cells or cells[0] == "Work front / status record" or re.fullmatch(r":?-+:?", cells[0]):
            continue
        issues.extend(f"{prefix}: {difference}" for difference in _row_issues(register, cells, seen))
    if not found_open:
        issues.append(f"{register}: missing {REGISTER_SECTION} section")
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
    print("Active work register rows and participating records are consistent.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
