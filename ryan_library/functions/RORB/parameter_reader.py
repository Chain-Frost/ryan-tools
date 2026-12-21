"""Compatibility exports for the canonical PyRORB parameter_reader module."""

from ._pyrorb import pyrorb_upgrade_error as _pyrorb_upgrade_error

try:
    from pyrorb.rorb_readers.parameter_reader import (
        read_cmd_parameters,
        read_saved_settings,
        resembles_saved_settings,
    )
    from pyrorb.rorb_readers.reader_types import (
        RorbDocument,
        Section,
        integer,
        number,
    )
except ImportError as exc:
    error = _pyrorb_upgrade_error("the canonical RORB batch and CSV readers")
    raise error from exc

__all__ = [
    "RorbDocument",
    "Section",
    "integer",
    "number",
    "read_cmd_parameters",
    "read_saved_settings",
    "resembles_saved_settings",
]
