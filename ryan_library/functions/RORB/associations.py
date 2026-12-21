"""Compatibility exports for the canonical PyRORB associations module."""

from ._pyrorb import pyrorb_upgrade_error as _pyrorb_upgrade_error

try:
    from pyrorb.rorb_readers.associations import (
        BatchEventKey,
        associate_batch_csvs,
        batch_event_key,
        compare_output_csv,
    )
    from pyrorb.rorb_readers.reader_types import (
        Record,
        RorbDocument,
        Section,
    )
    from pyrorb.rorb_readers.readers import (
        read_rorb_file,
    )
except ImportError as exc:
    error = _pyrorb_upgrade_error("the canonical RORB batch and CSV readers")
    raise error from exc

__all__ = [
    "BatchEventKey",
    "Record",
    "RorbDocument",
    "Section",
    "associate_batch_csvs",
    "batch_event_key",
    "compare_output_csv",
    "read_rorb_file",
]
