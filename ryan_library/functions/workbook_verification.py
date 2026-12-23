"""Stream the saved cells of a workbook table alongside its source rows."""

from collections.abc import Callable, Collection, Iterable
from typing import Protocol, TypeVar

_Value = TypeVar("_Value")


class _SavedCell(Protocol):
    @property
    def data_type(self) -> str: ...

    @property
    def value(self) -> object: ...


def verify_saved_rows(
    saved_rows: Iterable[Iterable[_SavedCell]],
    expected_rows: Iterable[Iterable[_Value]],
    *,
    matches: Callable[[object, _Value], bool],
    mismatch: str,
    forbidden_types: Collection[str] = ("e", "f"),
) -> None:
    """Require matching row and column counts, allowed cell types and matching values."""
    for row, (saved, expected) in enumerate(zip(saved_rows, expected_rows, strict=True), start=1):
        for column, (cell, value) in enumerate(zip(saved, expected, strict=True), start=1):
            if cell.data_type in forbidden_types or not matches(cell.value, value):
                msg = f"{mismatch.rstrip('.')}, row {row}, column {column}."
                raise ValueError(msg)
