"""Capability diagnostics do not trust PyTUFLOW's version alone."""

from __future__ import annotations

import subprocess
import sys

import pytest

from ryan_library.functions.tuflow import pytuflow_compatibility as compatibility


def test_real_build_capability_smoke() -> None:
    pytest.importorskip("pytuflow.batch_validation")
    api = compatibility.require_validation_api()
    assert api.diagnostic.available
    assert callable(api.validate_batch_inputs)


def test_validation_helper_import_is_lightweight() -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; from ryan_library.functions.tuflow.pytuflow_compatibility "
                "import check_validation_capabilities; assert 'pytuflow' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
