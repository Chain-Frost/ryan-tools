"""Tests for path_stuff.py."""

from pathlib import Path
from unittest.mock import MagicMock, patch

from ryan_library.functions.path_stuff import (
    convert_network_path_to_drive_letter,
    convert_to_relative_path,
    is_relative_to_current_directory,
)


def _outside_path() -> Path:
    cwd = Path.cwd()
    if cwd.drive:
        drive = "D:" if cwd.drive.upper() == "C:" else "C:"
        return Path(f"{drive}/non_existent_folder/file.txt")
    return cwd.parent / "other_folder" / "file.txt"


def test_is_relative_to_current_directory():
    cwd = Path.cwd()
    assert is_relative_to_current_directory(cwd / "subfolder" / "file.txt") is True
    assert is_relative_to_current_directory(_outside_path()) is False


def test_convert_network_path_to_drive_letter():
    network_path = r"\\bgersgtnas05.bge-resources.com\waterways\Project\data.csv"
    expected = Path(r"Q:\Project\data.csv")
    assert convert_network_path_to_drive_letter(Path(network_path)) == expected

    # If it doesn't match, return original
    assert convert_network_path_to_drive_letter(Path("C:/data.csv")) == Path("C:/data.csv")


def test_convert_to_relative_path_success():
    cwd = Path.cwd()
    sub_path = cwd / "test" / "file.txt"
    res = convert_to_relative_path(sub_path)
    assert res == Path("test/file.txt")


def test_convert_to_relative_path_absolute_fallback():
    # Different drive or root so it cannot be relative
    diff_path = _outside_path()
    res = convert_to_relative_path(diff_path)
    assert res == diff_path.absolute()


@patch("ryan_library.functions.path_stuff.is_relative_to_current_directory")
def test_convert_to_relative_path_value_error_fallback(mock_is_relative: MagicMock):
    # Force is_relative_to_current_directory to return True, but then relative_to raises ValueError
    mock_is_relative.return_value = True
    diff_path = Path("C:/non_existent_folder/file.txt")
    # This will raise ValueError when relative_to is called internally
    res = convert_to_relative_path(diff_path)
    assert res == diff_path
