"""Publish complete outputs on the same filesystem without replacing any existing path."""

from __future__ import annotations

import ctypes
import errno
import os
import sys
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from .file_verification import is_junction


def _publish_new_path(stage: Path, destination: Path) -> None:
    """Move a staged file or directory atomically, refusing existing destinations."""
    if os.name == "nt":
        stage.rename(destination)  # Windows refuses an existing destination.
        return
    # Match parquet_bundle's exclusive rename without importing processing code.
    # That module is part of the on-disk snapshot compatibility fingerprint.
    if sys.platform == "linux":
        renameat2: Any = getattr(ctypes.CDLL(None, use_errno=True), "renameat2", None)
        if renameat2 is None:
            raise OSError(errno.ENOTSUP, "Atomic no-clobber rename is unavailable")
        renameat2.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
        renameat2.restype = ctypes.c_int
        # AT_FDCWD on both sides, RENAME_NOREPLACE.
        if renameat2(-100, os.fsencode(stage), -100, os.fsencode(destination), 1) != 0:
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error), str(destination))
        return
    if sys.platform == "darwin":
        renamex_np: Any = getattr(ctypes.CDLL(None, use_errno=True), "renamex_np", None)
        if renamex_np is None:
            raise OSError(errno.ENOTSUP, "Atomic no-clobber rename is unavailable")
        renamex_np.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint]
        renamex_np.restype = ctypes.c_int
        # Darwin <sys/stdio.h> defines RENAME_EXCL as 0x00000004.
        if renamex_np(os.fsencode(stage), os.fsencode(destination), 0x00000004) != 0:
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error), str(destination))
        return
    raise OSError(errno.ENOTSUP, "Atomic no-clobber rename is unavailable on this OS")


@contextmanager
def staged_new_output(destination: Path) -> Generator[Path, None, None]:
    """Yield an absent path inside a private sibling directory and publish only on success.

    The caller creates and validates the file or tree and closes all handles.
    The destination parent must exist. A competing writer always wins over
    this operation if its destination appears before the exclusive rename.
    """
    destination = destination.absolute()
    if os.path.lexists(destination):
        raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), str(destination))
    with TemporaryDirectory(prefix=".ryan-stage-", dir=destination.parent) as temporary:
        staged = Path(temporary) / "payload"
        yield staged
        if staged.is_symlink() or is_junction(staged) or not (staged.is_file() or staged.is_dir()):
            msg = f"Missing or invalid staged output for {destination}"
            raise OSError(msg)
        _publish_new_path(staged, destination)
