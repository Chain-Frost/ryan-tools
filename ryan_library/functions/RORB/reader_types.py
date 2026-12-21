"""Compatibility exports for the canonical PyRORB reader_types module."""

from ._pyrorb import pyrorb_upgrade_error as _pyrorb_upgrade_error

try:
    from pyrorb.rorb_readers.reader_types import (
        NUMBER,
        Diagnostic,
        Record,
        RorbDocument,
        Section,
        Value,
        exact_number,
        integer,
        number,
        validate_series,
    )
except ImportError as exc:
    error = _pyrorb_upgrade_error("the canonical RORB batch and CSV readers")
    raise error from exc

__all__ = [
    "NUMBER",
    "Diagnostic",
    "Record",
    "RorbDocument",
    "Section",
    "Value",
    "exact_number",
    "integer",
    "number",
    "validate_series",
]
