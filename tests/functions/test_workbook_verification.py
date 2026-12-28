"""Check the shared table verifier against saved Excel cells."""

from pathlib import Path
from unittest.mock import patch

import pytest
from openpyxl import Workbook, load_workbook

from ryan_library.functions.workbook_verification import read_saved_workbook, verify_saved_rows


def same_type_and_value(actual: object, expected: object) -> bool:
    return type(actual) is type(expected) and actual == expected


def test_verify_saved_rows_retains_literal_values(tmp_path: Path) -> None:
    rows = [
        ("=Header", "Code", "Error text", "Enabled", "Count", "Missing", "Flow"),
        ("=1+1", "001", "#N/A", False, 0, None, 0.1234567890123456),
    ]
    path = tmp_path / "literal.xlsx"
    book = Workbook()
    sheet = book.active
    assert sheet is not None
    for values in rows:
        sheet.append(values)
    for address in ("A1", "A2", "C2"):
        sheet[address].data_type = "s"
    book.save(path)
    book.close()

    saved = load_workbook(path, read_only=True, data_only=False)
    try:
        sheet = saved["Sheet"]
        verify_saved_rows(sheet.iter_rows(), iter(rows), matches=same_type_and_value, mismatch="Changed cell")
        modified = [rows[0], ("=1+1", "001", "#N/A", 0, False, None, 0.1234567890123456)]
        with pytest.raises(ValueError, match="Changed cell"):
            verify_saved_rows(sheet.iter_rows(), modified, matches=same_type_and_value, mismatch="Changed cell")
    finally:
        saved.close()


@pytest.mark.parametrize("content", ["=1+1", "#N/A"])
def test_verify_saved_rows_leaves_executable_cell_policy_to_caller(tmp_path: Path, content: str) -> None:
    path = tmp_path / "types.xlsx"
    book = Workbook()
    book["Sheet"].append((content,))
    book.save(path)
    book.close()

    saved = load_workbook(path, read_only=True, data_only=False)
    try:
        sheet = saved["Sheet"]
        with pytest.raises(ValueError, match="Unexpected cell type"):
            verify_saved_rows(
                sheet.iter_rows(), [(content,)], matches=same_type_and_value, mismatch="Unexpected cell type"
            )
        verify_saved_rows(
            sheet.iter_rows(),
            [(content,)],
            matches=same_type_and_value,
            mismatch="Changed cell",
            forbidden_types=(),
        )
    finally:
        saved.close()


@pytest.mark.parametrize("expected", [[], [("A",), ("A",)], [()], [("A", "B")]])
def test_verify_saved_rows_requires_matching_dimensions(tmp_path: Path, expected: list[tuple[str, ...]]) -> None:
    path = tmp_path / "dimensions.xlsx"
    book = Workbook()
    book["Sheet"].append(("A",))
    book.save(path)
    book.close()

    saved = load_workbook(path, read_only=True, data_only=False)
    try:
        with pytest.raises(ValueError, match="zip"):
            verify_saved_rows(
                saved["Sheet"].iter_rows(), expected, matches=same_type_and_value, mismatch="Changed cell"
            )
    finally:
        saved.close()


def test_failed_verification_releases_file_while_traceback_is_live(tmp_path: Path) -> None:
    path = tmp_path / "stage.xlsx"
    book = Workbook()
    book["Sheet"].append(["Identifier"])
    book["Sheet"].append(["wrong"])
    book["Sheet"].append(["unread"])
    book.save(path)
    book.close()
    stream = path.open("rb")
    try:
        with (
            patch.object(Path, "open", return_value=stream),
            pytest.raises(ValueError, match="row 2, column 1") as failure,
        ):
            with read_saved_workbook(path) as saved:
                verify_saved_rows(
                    saved["Sheet"].iter_rows(),
                    [("Identifier",), ("expected",), ("unread",)],
                    matches=same_type_and_value,
                    mismatch="Cell changed",
                )
        assert failure.value.__traceback__ is not None
        assert stream.closed
        path.unlink()
    finally:
        stream.close()
