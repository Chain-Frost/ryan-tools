"""Compatibility exports for the canonical PyRORB output_reader module."""

from ._pyrorb import pyrorb_upgrade_error as _pyrorb_upgrade_error

try:
    from pyrorb.rorb_readers.output_reader import (
        HydrographSiteColumn,
        bind_output_site_columns,
        read_output,
    )
    from pyrorb.rorb_readers.reader_types import (
        Record,
        RorbDocument,
        Section,
        exact_number,
        integer,
        number,
        validate_series,
    )
    from pyrorb.rorb_readers.result_readers import (
        read_sites,
        report_metadata,
    )
except ImportError as exc:
    error = _pyrorb_upgrade_error("the canonical RORB batch and CSV readers")
    raise error from exc

__all__ = [
    "HydrographSiteColumn",
    "Record",
    "RorbDocument",
    "Section",
    "bind_output_site_columns",
    "exact_number",
    "integer",
    "number",
    "read_output",
    "read_sites",
    "report_metadata",
    "validate_series",
]
