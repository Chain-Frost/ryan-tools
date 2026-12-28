import os
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

import pytest


@pytest.fixture
def mock_csv_file(tmp_path: Path) -> Generator[Path]:
    """
    Creates a temporary CSV file with specified content.
    Usage:
        def test_something(mock_csv_file):
            csv_path = mock_csv_file
            csv_path.write_text("header1,header2\nval1,val2")
            # ... use csv_path
    """
    file_path = tmp_path / "test_file.csv"
    yield file_path
    if file_path.exists():
        file_path.unlink()


@pytest.fixture
def sample_data_path() -> Path:
    """
    Returns the path to the sample data directory.
    Assumes tests are run from the repository root.
    """
    # Adjust this path based on where real sample data is stored if available
    # For now, we point to a 'data' folder relative to this conftest
    return Path(__file__).parent / "data"


@pytest.fixture
def create_dummy_csv(tmp_path: Path):
    """
    Factory fixture to create a CSV file with specific name and content.
    """

    def _create(filename: str, content: str) -> Path:
        p = tmp_path / filename
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(content, encoding="utf-8")
        return p

    return _create


@pytest.fixture
def change_cwd():
    """Fixture that returns a context manager to temporarily change the working directory."""

    @contextmanager
    def _change_cwd(path: Path):
        original_cwd = Path.cwd()
        os.chdir(path)
        try:
            yield
        finally:
            os.chdir(original_cwd)

    return _change_cwd
