"""Validate CSV structure and write literal text for spreadsheets."""

import csv
import io
import re
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping
from math import isfinite
from pathlib import Path

_SIGNED_NUMBER = re.compile(r"[+-](?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")


def read_csv_structure(
    data: bytes, *, source: str | Path, strict: bool = True
) -> tuple[tuple[str, ...], Iterator[tuple[int, dict[str, str]]]]:
    """Read unique headers and yield width-checked rows with their starting line numbers."""
    try:
        reader = csv.reader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=strict)
        headers = tuple(next(reader, ()))
    except UnicodeDecodeError as exc:
        msg = f"{source}: CSV must be encoded as UTF-8."
        raise ValueError(msg) from exc
    except csv.Error as exc:
        msg = f"{source}: invalid CSV header ({exc})."
        raise ValueError(msg) from exc
    if not headers:
        msg = f"{source}: CSV requires a header row."
        raise ValueError(msg)
    duplicate_headers = [repr(header) for header, count in Counter(headers).items() if count > 1]
    if duplicate_headers:
        msg = f"{source}: duplicate CSV header(s) {', '.join(duplicate_headers)}."
        raise ValueError(msg)

    def rows() -> Iterator[tuple[int, dict[str, str]]]:
        row_number = reader.line_num + 1
        try:
            for cells in reader:
                if cells:
                    if len(cells) != len(headers):
                        msg = f"{source}: CSV row {row_number} expected {len(headers)} columns, found {len(cells)}."
                        raise ValueError(msg)
                    yield row_number, dict(zip(headers, cells, strict=True))
                row_number = reader.line_num + 1
        except csv.Error as exc:
            msg = f"{source}: invalid CSV row {row_number} ({exc})."
            raise ValueError(msg) from exc

    return headers, rows()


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
