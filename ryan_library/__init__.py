"""Shared Python library for ryan-tools.

Import maintained classes, functions, processors and orchestrators from their
public modules. Deprecated script forwarding aliases were removed on 2026-10-18.
"""

from __future__ import annotations

import logging
import os
import sys
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from loguru import Record


_PACKAGE_ROOTS = frozenset({__name__, "ryan_core", "ryan_spatial", "ryan_hydrology", "ryan_crossings", "ryan_tuflow"})


def _include_default_stderr_record(record: Record) -> bool:
    """Keep warnings and errors from Ryan packages and all unrelated records."""
    name = record["name"]
    return record["level"].no >= logging.WARNING or name is None or name.partition(".")[0] not in _PACKAGE_ROOTS


def _quiet_default_stderr() -> None:
    """Set the package threshold on Loguru's automatically installed stderr sink."""
    if "LOGURU_LEVEL" in os.environ:
        return

    try:
        import loguru
    except ModuleNotFoundError as error:
        if error.name != "loguru":
            raise
        # Some source-only tooling imports package metadata without dependencies.
        return

    # Loguru reserves ID 0 for its automatic stderr handler when autoinit is
    # enabled. Its public API cannot filter an existing handler in place.
    defaults = getattr(loguru, "_defaults", None)
    if not getattr(defaults, "LOGURU_AUTOINIT", False):
        return
    handlers = getattr(getattr(loguru.logger, "_core", None), "handlers", {})
    handler = handlers.get(0)
    if handler is None:
        return
    stream = getattr(getattr(handler, "_sink", None), "_stream", None)
    if (
        stream is not None
        and (stream is sys.stderr or stream is sys.__stderr__)
        and getattr(handler, "levelno", None) == logging.DEBUG
        and getattr(handler, "_filter", _include_default_stderr_record) is None
    ):
        handler._filter = _include_default_stderr_record  # noqa: SLF001


_quiet_default_stderr()
