"""Check the consumer logging entry point with an installed Ryan Core worker."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
HARNESS = REPO_ROOT / "tests" / "support" / "loguru_multiprocessing_harness.py"


def test_consumer_listener_receives_core_worker_records_once(tmp_path: Path) -> None:
    log_file = tmp_path / "shared.log"
    result = subprocess.run(
        [sys.executable, str(HARNESS), "--log-file", str(log_file)],
        cwd=REPO_ROOT,
        env={**os.environ, "PYTHONPATH": str(REPO_ROOT)},
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    recorded = log_file.read_text(encoding="utf-8")
    for marker in ("CONSUMER_INFO", "CORE_WORKER_INFO"):
        assert result.stdout.count(marker) == 1
        assert recorded.count(marker) == 1
    assert "CORE_WORKER_DEBUG" not in result.stdout
    assert recorded.count("CORE_WORKER_DEBUG") == 1
