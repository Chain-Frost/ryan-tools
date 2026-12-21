"""Compatibility exports for the canonical PyRORB result_readers module."""

from ._pyrorb import pyrorb_upgrade_error as _pyrorb_upgrade_error

try:
    from pyrorb.rorb_readers.reader_types import (
        Record,
        RorbDocument,
        Section,
        integer,
        number,
        validate_series,
    )
    from pyrorb.rorb_readers.result_readers import (
        read_batch,
        read_csv,
        read_sites,
        report_metadata,
    )
except ImportError as exc:
    error = _pyrorb_upgrade_error("the canonical RORB batch and CSV readers")
    raise error from exc

__all__ = [
    "Record",
    "RorbDocument",
    "Section",
    "integer",
    "number",
    "read_batch",
    "read_csv",
    "read_sites",
    "report_metadata",
    "validate_series",
]
