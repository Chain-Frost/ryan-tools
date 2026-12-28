"""Compatibility exports for the canonical PyRORB readers module."""

from ._pyrorb import pyrorb_upgrade_error as _pyrorb_upgrade_error

try:
    from pyrorb.rorb_readers.output_reader import (
        read_output,
    )
    from pyrorb.rorb_readers.parameter_reader import (
        read_cmd_parameters,
        read_saved_settings,
        resembles_saved_settings,
    )
    from pyrorb.rorb_readers.reader_types import (
        RorbDocument,
    )
    from pyrorb.rorb_readers.readers import (
        MAX_FILE_BYTES,
        read_rorb_bytes,
        read_rorb_file,
        read_rorb_table_bytes,
        read_rorb_table_file,
    )
    from pyrorb.rorb_readers.result_readers import (
        read_batch,
        read_csv,
    )
except ImportError as exc:
    error = _pyrorb_upgrade_error("the canonical RORB batch and CSV readers")
    raise error from exc

__all__ = [
    "MAX_FILE_BYTES",
    "RorbDocument",
    "read_batch",
    "read_cmd_parameters",
    "read_csv",
    "read_output",
    "read_rorb_bytes",
    "read_rorb_file",
    "read_rorb_table_bytes",
    "read_rorb_table_file",
    "read_saved_settings",
    "resembles_saved_settings",
]
