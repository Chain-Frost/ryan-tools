"""Stream the saved cells of a workbook table alongside its source rows."""

from __future__ import annotations

from collections.abc import Callable, Collection, Generator, Iterable
from contextlib import closing, contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Protocol, TypeVar

if TYPE_CHECKING:
    from openpyxl import Workbook

_Value = TypeVar("_Value")


class _SavedCell(Protocol):
    @property
    def data_type(self) -> str: ...

    @property
    def value(self) -> object: ...


@contextmanager
def read_saved_workbook(path: Path) -> Generator[Workbook, None, None]:
    """Release the staged file even if a verifier stops midway through a sheet."""
    from openpyxl import load_workbook

    # A failed row comparison can leave a ZIP iterator alive in its traceback.
    # Own the underlying stream so Windows can remove the stage immediately.
    with path.open("rb") as stream, closing(load_workbook(stream, read_only=True, data_only=False)) as book:
        yield book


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
