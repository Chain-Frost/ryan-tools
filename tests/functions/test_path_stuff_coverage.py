"""Tests for the configured consumer network-path mapping."""

from pathlib import Path

from ryan_library.functions.path_stuff import convert_network_path_to_drive_letter


def test_convert_network_path_to_drive_letter():
    network_path = r"\\bgersgtnas05.bge-resources.com\waterways\Project\data.csv"
    expected = Path(r"Q:\Project\data.csv")
    assert convert_network_path_to_drive_letter(Path(network_path)) == expected

    # If it doesn't match, return original
    assert convert_network_path_to_drive_letter(Path("C:/data.csv")) == Path("C:/data.csv")
