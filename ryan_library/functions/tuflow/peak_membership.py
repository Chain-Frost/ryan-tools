"""Check identities independently of finite hydraulic values in one duration group."""

from collections import Counter
from collections.abc import Sequence
from itertools import repeat
from re import fullmatch

import pandas as pd

from ...classes.tuflow_string_classes import TuflowStringParser


def tp_identity(value: object, fallback: object = None) -> str | None:
    """Normalize standard TP labels, preserving custom IDs before any numeric fallback."""
    text = str(value).strip()
    if text.casefold() in {"", "none", "nan", "<na>", "nat"}:
        return tp_identity(fallback) if fallback is not None else None
    if fullmatch(r"(?:[Tt][Pp]\s*)?[0-9]{1,2}(?:\.0+)?", text):
        return TuflowStringParser.normalize_tp_label(text)
    # A project may use its own event IDs. Never extract arbitrary embedded digits.
    return text


def tp_row_identity(row: pd.Series) -> str | None:
    """Read the identity from the same source row as the selected peak."""
    return tp_identity(row.get("tp_text"), row.get("tp_numeric"))


def fill_missing_tp_labels(rows: pd.DataFrame) -> None:
    """Fill absent labels on selected rows only, preserving source spelling such as '02'."""
    if "tp_numeric" not in rows or rows.empty:
        return
    labels: list[str | None] = rows["tp_text"].tolist() if "tp_text" in rows else [None for _ in rows.index]
    changed = False
    for index, raw in enumerate(labels):
        if tp_identity(raw) is None and (label := tp_identity(rows["tp_numeric"].iloc[index])) is not None:
            labels[index] = label
            changed = True
    if changed:
        rows["tp_text"] = pd.Series(labels, index=rows.index)


def tp_schedule(expected_tps: Sequence[str] | None) -> frozenset[str] | None:
    """Validate an independently supplied plan. Do not infer a plan from a count."""
    if expected_tps is None:
        return None
    labels = frozenset(label for value in expected_tps if (label := tp_identity(value)))
    if isinstance(expected_tps, str) or not labels or len(labels) != len(expected_tps):
        msg = "Supply a nonempty sequence of distinct, nonblank expected TP IDs"
        raise ValueError(msg)
    return labels


def tp_membership(group: pd.DataFrame, plan: frozenset[str] | None) -> dict[str, object]:
    """Report missing evidence, duplicates and plan discrepancies before filtering."""
    text = group.get("tp_text", repeat(None, len(group)))
    numeric = group.get("tp_numeric", repeat(None, len(group)))
    counts = Counter(
        label for raw, fallback in zip(text, numeric, strict=True) if (label := tp_identity(raw, fallback))
    )
    absent = len(group) - counts.total()
    warnings: list[str] = []
    if absent:
        warnings.append(f"{absent} without TP ID")
    duplicates = sorted(label for label, count in counts.items() if count > 1)
    if duplicates:
        warnings.append("duplicate " + ", ".join(duplicates))
    if plan is not None:
        if missing := sorted(plan - counts.keys()):
            warnings.append("missing " + ", ".join(missing))
        if extra := sorted(counts.keys() - plan):
            warnings.append("unexpected " + ", ".join(extra))
    return {
        "count_total": len(group),
        "count_distinct_TP": len(counts),
        "tp_membership_status": "WARNING" if warnings else ("UNCHECKED" if plan is None else "MATCHED"),
        "tp_membership_warning": "; ".join(warnings),
    }


def tp_duration_warnings(group: pd.DataFrame) -> list[str]:
    """Describe membership issues with their duration labels where available."""
    if "tp_membership_warning" not in group:
        return []
    durations = group.get("duration_text", pd.Series("unknown duration", index=group.index))
    return [
        f"{duration}: {warning}"
        for duration, warning in zip(durations, group["tp_membership_warning"], strict=True)
        if pd.notna(warning) and warning
    ]


def attach_tp_coverage(duration_rows: pd.DataFrame, result: pd.DataFrame, group_columns: list[str]) -> pd.DataFrame:
    """Attach whole-cohort coverage alongside the governing bin's membership."""
    if result.empty or "tp_coverage_status" in result or "tp_membership_status" not in duration_rows:
        return result
    coverage: list[dict[str, object]] = []
    for key, group in duration_rows.groupby(group_columns, observed=True, dropna=False):
        warnings = tp_duration_warnings(group)
        matched = group["tp_membership_status"].eq("MATCHED").all()
        coverage.append(
            {
                **dict(zip(group_columns, key, strict=True)),
                "tp_coverage_status": "WARNING" if warnings else ("MATCHED" if matched else "UNCHECKED"),
                "tp_coverage_warning": "; ".join(warnings),
            }
        )
    return result.merge(pd.DataFrame(coverage), on=group_columns, how="left", validate="many_to_one")
