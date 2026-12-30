"""Run inexpensive PR checks first without partitioning the selected pytest suite."""

import os
from pathlib import Path

import pytest


@pytest.hookimpl(trylast=True)
def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Preserve collection order within both groups and reject stale priorities."""
    first = {Path(name).absolute() for name in os.environ.get("VALIDATION_FIRST", "").split()}
    if not first:
        return
    paths = {item.path for item in items}
    if missing := first - paths:
        message = f"Validation modules missing from the collected suite: {sorted(missing)}"
        raise pytest.UsageError(message)
    items.sort(key=lambda item: item.path not in first)
