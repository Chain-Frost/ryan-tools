"""Review the IMP-021 attempt and exception CSVs without changing the master workbook."""

import csv
from collections import Counter
from datetime import date
from importlib import import_module
from math import isfinite
from pathlib import Path

from pandas import DataFrame

from ..parse_tlf import is_complete_tlf, search_for_completion
from .population_review import Attempt, PopulationPlan, attempt_problem

_CONDITIONS = ("solver_build", "host", "execution_profile", "workload_ref")


def _read(path: Path, project: str, plan: PopulationPlan, required: tuple[str, ...]) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        names = reader.fieldnames or []
        if len(names) != len(set(names)) or not {"project", "plan_ref", "run_id", "attempt_ref", *required}.issubset(
            names
        ):
            msg = f"Missing or duplicate columns in {path.name}"
            raise ValueError(msg)
        rows = list(reader)
    for row in rows:
        if (
            None in row
            or None in row.values()
            or not project.strip()
            or (row["project"], row["plan_ref"]) != (project, plan.reference)
        ):
            msg = f"Malformed or out-of-scope row in {path.name}"
            raise ValueError(msg)
    return rows


def _hours(attempt: Attempt) -> float | None:
    values: dict[str, str | float] = {}
    flag = 0
    section: str | None = None
    try:
        with attempt.log.open(encoding="utf-8", errors="replace") as stream:
            for line in stream:
                values, flag, section = search_for_completion(line, values, flag, section)
    except OSError:
        return None
    hours = float(values.get("Final_RunTime", 0))
    return hours if is_complete_tlf(values, flag) and isfinite(hours) and hours > 0 else None


def _comparison(
    row: dict[str, str], by_ref: dict[str, dict[str, str]], clocks: dict[str, float]
) -> tuple[float | None, str | None]:
    reference = row["baseline_attempt"]
    if not reference:
        return None, None
    base = by_ref.get(reference)
    if base is None or reference == row["attempt_ref"] or reference not in clocks or row["attempt_ref"] not in clocks:
        return None, "Unverified baseline or clock"
    if any(not row[k].strip() or base[k] != row[k] for k in _CONDITIONS):
        return None, "Different or unknown timing conditions"
    change = 100 * ((clocks[row["attempt_ref"]] - clocks[reference]) / clocks[reference])
    if not isfinite(change):
        return None, "Invalid time ratio"
    return change, None


def _unique_log(plan: PopulationPlan, attempt: Attempt, log: Path) -> bool:
    matches = [a.reference for a in plan.attempts if a.log.absolute().parts[-len(log.parts) :] == log.parts]
    return matches == [attempt.reference]


def _clock_index(plan: PopulationPlan, rows: dict[str, dict[str, str]]) -> dict[str, float]:
    clocks: dict[str, float] = {}
    for attempt in plan.attempts:
        row = rows.get(attempt.reference)
        if not row or row["run_id"] != attempt.run or row["source_status"] != "Complete" or attempt_problem(attempt):
            continue
        log = Path(row["log_ref"])
        if not log.parts or ".." in log.parts:
            continue
        if not _unique_log(plan, attempt, log):
            continue
        hours = _hours(attempt)
        if hours is not None and row["clock_h"] and hours == float(row["clock_h"]):
            clocks[attempt.reference] = hours
    return clocks


def _master_matches(
    snapshot: tuple[str, Path], sheet: str, plan: PopulationPlan, records: list[dict[str, str]]
) -> set[str]:
    """Verify a frozen, plan-scoped worksheet with headers in row one."""
    label, path = snapshot
    logs = {a.reference: a.log.absolute() for a in plan.attempts}
    expected = {int(r["master_row"]): r for r in records if r["master_snapshot"] == label and r["master_row"]}
    matched: set[str] = set()
    workbook = import_module("openpyxl").load_workbook(path, read_only=True, data_only=False)
    try:
        values = iter(workbook[sheet].values)
        header = next(values, ())
        fields = ("Runcode", "orig_log_path", "Final_RunTime")
        if any(header.count(name) != 1 for name in fields):
            msg = "Expected unique Runcode, orig_log_path and Final_RunTime headers"
            raise ValueError(msg)
        indexes = [header.index(name) for name in fields]
        for number, cells in enumerate(values, 2):
            if all(value is None for value in cells):
                continue
            if number not in expected:
                msg = f"Unmapped master row {number}"
                raise ValueError(msg)
            run, source, hours = (cells[i] for i in indexes)
            row = expected[number]
            if (
                run == row["run_id"]
                and isinstance(source, str)
                and Path(source) == logs[row["attempt_ref"]]
                and type(hours) in (float, int)
                and row["clock_h"]
                and hours == float(row["clock_h"])
            ):
                matched.add(row["attempt_ref"])
    finally:
        workbook.close()
    return matched


def _check_numbers(records: list[dict[str, str]]) -> None:
    for record in records:
        number = record["master_row"]
        if number and (not number.isdecimal() or int(number) < 2 or str(int(number)) != number):
            msg = "Use canonical worksheet row numbers starting at 2"
            raise ValueError(msg)


def _attempt_rows(
    plan: PopulationPlan, records: list[dict[str, str]], snapshot: tuple[str, Path] | None, sheet: str
) -> DataFrame:
    selected = plan.latest()
    by_ref = {r["attempt_ref"]: r for r in records}
    if len(by_ref) != len(records) or not by_ref.keys() <= {a.reference for a in plan.attempts}:
        msg = "Duplicate or unknown attempt in performance ledger"
        raise ValueError(msg)
    _check_numbers(records)
    verified: set[str] = _master_matches(snapshot, sheet, plan, records) if snapshot else set()
    masters = Counter((r["master_snapshot"], r["master_row"]) for r in records)
    clocks = _clock_index(plan, by_ref)
    rows: list[dict[str, object]] = []
    required = {key.run for key in plan.required}
    for a in plan.attempts:
        row = by_ref.get(a.reference, {})
        issues: list[str] = []
        if a.run not in required:
            issues.append("Unplanned run")
        if a.reference not in clocks:
            issues.append("Missing or inconsistent completion, log or clock")
        master = (row.get("master_snapshot", ""), row.get("master_row", ""))
        if not all(master) or masters[master] != 1 or a.reference not in verified:
            issues.append("Unverified or duplicate master row")
        change, reason = _comparison(row, by_ref, clocks) if row else (None, None)
        if reason:
            issues.append(reason)
        if row.get("decision") == "Hold":
            issues.append("Reviewer hold")
        rows.append(
            {
                "plan_ref": plan.reference,
                "result_run": a.run,
                "attempt_ref": a.reference,
                "selected_attempt": selected[a.run] == a,
                "evidence_ref": str(a.log),
                "clock_h": clocks.get(a.reference),
                "baseline_attempt": row.get("baseline_attempt") or None,
                "change_pct": change,
                "master_snapshot": master[0] or None,
                "master_row": master[1] or None,
                "append_outcome": row.get("append_outcome") or None,
                **{key: row.get(key) or None for key in _CONDITIONS},
                "review_status": "Hold" if issues else "Matched",
                "reason": "; ".join(issues) or None,
            }
        )
    for run in sorted(required - selected.keys()):
        rows.append({"plan_ref": plan.reference, "result_run": run, "review_status": "Hold", "reason": "No attempt"})
    return DataFrame(rows, dtype=object).replace({float("nan"): None})


def _exception_rows(plan: PopulationPlan, history: list[dict[str, str]]) -> DataFrame:
    runs = {a.reference: a.run for a in plan.attempts}
    known = {key.run for key in plan.required} | set(runs.values())
    latest: dict[str, int] = {}
    identity: dict[str, tuple[str, str]] = {}
    keys: set[tuple[str, int]] = set()
    rows: list[dict[str, object]] = []
    for row in history:
        key, version = row["exception_id"], int(row["revision"])
        run, ref = row["run_id"], row["attempt_ref"]
        if (
            identity.setdefault(key, (run, ref)) != (run, ref)
            or not key.strip()
            or version < 1
            or (key, version) in keys
            or run not in known
            or (ref and runs.get(ref) != run)
        ):
            msg = "Invalid exception revision or orphan run/attempt"
            raise ValueError(msg)
        keys.add((key, version))
        latest[key] = max(version, latest.get(key, 0))
    for row in history:
        key = row["exception_id"]
        current = latest[key] == int(row["revision"])
        decided = row["state"] in {"Closed", "Accepted"} and all(
            row[k].strip() for k in ("decision_ref", "reviewer", "review_date", "evidence_ref")
        )
        if decided:
            date.fromisoformat(row["review_date"])
        rows.append(
            {
                **{k: v or None for k, v in row.items() if k != "run_id"},
                "result_run": row["run_id"],
                "review_status": ("Decided" if decided else "Hold") if current else "Superseded",
            }
        )
    return DataFrame(rows, dtype=object)


def performance_tables(
    plan: PopulationPlan,
    *,
    project: str,
    attempts: Path,
    exceptions: Path,
    master: tuple[str, Path] | None = None,
    sheet: str = "Log Summary",
) -> dict[str, DataFrame]:
    """Read one project and plan. Supply reviewed master row links from a frozen snapshot.

    Supply (snapshot ID, workbook path) for a plan-scoped master check.
    Missing master verification holds the row. Recompute timing deltas from TLF clocks. Never infer hydraulic acceptance.
    """
    records = _read(
        attempts,
        project,
        plan,
        (
            "log_ref",
            "source_status",
            "clock_h",
            "baseline_attempt",
            "master_snapshot",
            "master_row",
            "append_outcome",
            "decision",
            *_CONDITIONS,
        ),
    )
    history = _read(
        exceptions,
        project,
        plan,
        ("exception_id", "revision", "state", "evidence_ref", "decision_ref", "reviewer", "review_date"),
    )
    tables = {"Attempts": _attempt_rows(plan, records, master, sheet)}
    if history:
        tables["Exceptions"] = _exception_rows(plan, history)
    return tables
