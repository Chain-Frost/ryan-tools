"""Exercise the Darwin exclusive rename contract on POSIX test hosts."""

import errno
import os
from pathlib import Path
from unittest.mock import ANY, patch

import pytest

from ryan_library.functions import file_publication


@pytest.mark.skipif(os.name == "nt", reason="Windows uses Path.rename directly")
def test_darwin_preserves_competing_output(tmp_path: Path) -> None:
    destination = tmp_path / "rain.csv"

    def publish() -> None:
        with file_publication.staged_new_output(destination) as stage:
            stage.write_bytes(b"new")
            destination.write_bytes(b"competing")

    with (
        patch("sys.platform", "darwin"),
        patch("ctypes.CDLL") as library,
        patch("ctypes.get_errno", return_value=errno.EEXIST),
    ):
        rename = library.return_value.renamex_np
        rename.return_value = -1
        with pytest.raises(FileExistsError):
            publish()
        library.assert_called_once_with(None, use_errno=True)
        rename.assert_called_once_with(ANY, os.fsencode(destination), 4)
    assert destination.read_bytes() == b"competing"
    assert list(tmp_path.iterdir()) == [destination]
