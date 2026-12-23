"""Literal text handling for CSVs that analysts open in spreadsheets."""

import csv
import re
from collections.abc import Iterable, Mapping
from math import isfinite
from pathlib import Path

_SIGNED_NUMBER = re.compile(r"[+-](?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")


def safe_cell(value: object, *, allow_signed_numeric_text: bool = False) -> object:
    """Escape formula-like text while retaining actual numbers and missing values.

    Leave finite signed decimal and scientific-notation strings untouched only
    when the caller expects numeric text, such as coordinates read from a CSV.
    """
    if not isinstance(value, str) or not value.lstrip().startswith(("=", "+", "-", "@")):
        return value
    stripped = value.strip()
    if allow_signed_numeric_text and _SIGNED_NUMBER.fullmatch(stripped) and isfinite(float(stripped)):
        return value
    return "'" + value


def write_safe_csv(
    path: Path,
    fields: Iterable[str],
    rows: Iterable[Mapping[str, object]],
    *,
    allow_signed_numeric_text: bool = False,
) -> None:
    """Create a new analyst-facing UTF-8 CSV, escaping each data cell."""
    with path.open("x", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(fields))
        writer.writeheader()
        writer.writerows(
            {key: safe_cell(value, allow_signed_numeric_text=allow_signed_numeric_text) for key, value in row.items()}
            for row in rows
        )
