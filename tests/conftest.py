"""Repository-wide pytest configuration."""

from collections.abc import Callable
from pathlib import Path

import pytest

TEST_DATA_ROOT: Path = Path(__file__).absolute().parent / "test_data"
REQUIRED_TEST_DATA_PATHS: tuple[Path, ...] = (
    TEST_DATA_ROOT / "expected_files.json",
    TEST_DATA_ROOT / "raster" / "expected.json",
    TEST_DATA_ROOT / "tlf_regression_snapshot.json",
    TEST_DATA_ROOT / "tuflow",
)


@pytest.fixture(scope="session")
def project_test_data() -> Callable[[str], Path]:
    """Locate one required fixture from the maintained test-data submodule."""

    def locate(relative: str) -> Path:
        path = TEST_DATA_ROOT / relative
        _require_test_data(path)
        return path

    return locate


@pytest.fixture(scope="session")
def raster_test_data(project_test_data: Callable[[str], Path]) -> Path:
    """Return the verified root of the synthetic raster fixture suite."""
    return project_test_data("raster/expected.json").parent


def _require_test_data(*paths: Path) -> None:
    missing_paths = [path for path in paths if not path.exists()]
    if not missing_paths:
        return

    missing_text: str = "\n".join(f"- {path}" for path in missing_paths)
    msg = (
        "Required test data is missing or incomplete at tests/test_data.\n"
        "Run: git submodule update --init tests/test_data\n"
        f"Missing paths:\n{missing_text}"
    )
    raise pytest.UsageError(msg)


def pytest_addoption(parser: pytest.Parser) -> None:
    """Expose the pre-collection check for hosted integration runs."""
    parser.addoption(
        "--require-test-data", action="store_true", help="Check the full fixture submodule before collection."
    )


def pytest_sessionstart(session: pytest.Session) -> None:
    """Check the full data set only when the invocation requires it."""
    if session.config.getoption("--require-test-data"):
        _require_test_data(*REQUIRED_TEST_DATA_PATHS)
