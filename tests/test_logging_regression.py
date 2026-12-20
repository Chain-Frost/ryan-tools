import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT: Path = Path(__file__).resolve().parents[1]
HARNESS_SCRIPT: Path = REPO_ROOT / "tests" / "processors" / "tuflow" / "module11_logging_harness.py"

POMM_SCRIPT = """
import json
import sys
from pathlib import Path

from ryan_library.processors.tuflow.other_processors.POMMProcessor import POMMProcessor

path = Path(sys.argv[1])
processor = POMMProcessor(file_path=path)
processor.process()
assert processor.processed
selection = processor.df.loc[processor.df["Location"] == "RBig_022", ["Location", "Max", "SignedAbsMax"]]
print(json.dumps(selection.to_dict("records")))

no_match = POMMProcessor(file_path=path, entity_filter=frozenset({"AnotherLocation"}))
no_match.process()
assert no_match.filtered_empty and no_match.df.empty
"""
POMM_RESULT = '[{"Location": "RBig_022", "Max": 5.0, "SignedAbsMax": -7.0}]\n'


@pytest.fixture
def pomm_path(tmp_path: Path) -> Path:
    path = tmp_path / "Run_POMM.csv"
    path.write_text(
        "Run,Location,Flow\n"
        "Run,Time,RBig_022\n"
        "Run,Maximum (Extracted from Time Series),5\n"
        "Run,Time of Maximum,1\n"
        "Run,Minimum (Extracted From Time Series),-7\n"
        "Run,Time of Minimum,2\n",
        encoding="utf-8",
    )
    return path


def _run_direct_script(
    source: str, *paths: Path, loguru_env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    env = {name: value for name, value in os.environ.items() if not name.startswith("LOGURU_")}
    env.update(loguru_env or {})
    env["PYTHONPATH"] = str(REPO_ROOT)
    return subprocess.run(
        [sys.executable, "-B", "-c", source, *(str(path) for path in paths)],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
    )


def test_package_import_succeeds_without_loguru() -> None:
    result = _run_direct_script(
        """
import sys

sys.modules["loguru"] = None
import ryan_library
""",
    )
    assert result.stdout == result.stderr == ""


def test_direct_pomm_is_quiet(pomm_path: Path) -> None:
    result = _run_direct_script(POMM_SCRIPT, pomm_path)
    assert result.stdout == POMM_RESULT
    assert result.stderr == ""


def test_direct_pomm_keeps_warnings_and_errors(tmp_path: Path) -> None:
    invalid = tmp_path / "Invalid_POMM.csv"
    invalid.write_text("Mismatched,Location,Flow\nMismatched,Time,RBig_022\n", encoding="utf-8")
    result = _run_direct_script(
        """
import sys
from pathlib import Path
from ryan_library.processors.tuflow.other_processors.POMMProcessor import POMMProcessor

processor = POMMProcessor(file_path=Path(sys.argv[1]))
processor.process()
assert not processor.processed and not processor.filtered_empty and processor.input_health == "INVALID"
""",
        invalid,
    )
    assert result.stdout == ""
    assert "WARNING" in result.stderr
    assert "does not match filename-derived run code" in result.stderr
    assert "ERROR" in result.stderr
    assert "Invalid_POMM.csv" in result.stderr
    assert "Header mismatch for POMM data" in result.stderr


def test_direct_nmx_is_quiet() -> None:
    path = REPO_ROOT / "tests/test_data/tuflow/tutorials/Module_11/results/plot/csv/M11_5m_001_1d_Nmx.csv"
    result = _run_direct_script(
        """
import sys
from pathlib import Path
from ryan_library.processors.tuflow.maximums_1d.NmxProcessor import NmxProcessor

processor = NmxProcessor(file_path=Path(sys.argv[1]))
processor.process()
assert processor.processed and not processor.df.empty
""",
        path,
    )
    assert result.stdout == result.stderr == ""


def test_direct_serial_notebook_helper_is_quiet(pomm_path: Path) -> None:
    result = _run_direct_script(
        """
import sys
from pathlib import Path
from ryan_library.functions.tuflow.notebook_helpers import load_tuflow_data

collection = load_tuflow_data([Path(sys.argv[1]).parent], ["POMM"], parallel=False)
assert len(collection.processors) == 1 and collection.processors[0].processed
""",
        pomm_path,
    )
    assert result.stdout == result.stderr == ""


def test_direct_pomm_respects_caller_sinks(pomm_path: Path) -> None:
    result = _run_direct_script(
        """
import sys
from loguru import logger

logger.add(sys.stdout, level="INFO", format="{message}")
logger.info("Caller diagnostic before import")
"""
        + POMM_SCRIPT
        + """
logger.info("Caller diagnostic after import")
""",
        pomm_path,
        loguru_env={"LOGURU_FORMAT": "{message}", "LOGURU_COLORIZE": "False"},
    )
    assert result.stdout.count("POMM processed successfully.") == 1
    assert result.stdout.count(POMM_RESULT) == 1
    assert result.stdout.count("Caller diagnostic before import") == 1
    assert result.stdout.count("Caller diagnostic after import") == 1
    assert result.stderr.splitlines() == ["Caller diagnostic before import", "Caller diagnostic after import"]


def test_direct_pomm_preserves_caller_owned_stderr_when_autoinit_is_disabled(pomm_path: Path) -> None:
    result = _run_direct_script(
        """
import sys
from loguru import logger

logger.add(sys.stderr, level="DEBUG", format="{message}")
"""
        + POMM_SCRIPT,
        pomm_path,
        loguru_env={"LOGURU_AUTOINIT": "False"},
    )
    assert result.stdout == POMM_RESULT
    assert result.stderr.count("POMM processed successfully.") == 1
    assert "Loaded processingParts" in result.stderr


@pytest.mark.parametrize("level", ["INFO", "DEBUG"])
def test_direct_pomm_honours_explicit_default_level(pomm_path: Path, level: str) -> None:
    result = _run_direct_script(POMM_SCRIPT, pomm_path, loguru_env={"LOGURU_LEVEL": level})
    assert result.stdout == POMM_RESULT
    assert "POMM processed successfully." in result.stderr
    assert ("Loaded processingParts" in result.stderr) is (level == "DEBUG")


def test_direct_pomm_debug_file_with_info_console(pomm_path: Path, tmp_path: Path) -> None:
    log_file = tmp_path / "processor.log"
    result = _run_direct_script(
        """
import sys
from ryan_library.functions.loguru_helpers import configure_serial_logging

configure_serial_logging(console_log_level="INFO", log_file=sys.argv[2], file_log_level="DEBUG")
"""
        + POMM_SCRIPT,
        pomm_path,
        log_file,
    )
    assert result.stdout.count("POMM processed successfully.") == 1
    assert result.stdout.count(POMM_RESULT) == 1
    assert "Loaded processingParts" not in result.stdout
    assert result.stderr == ""
    assert "Loaded processingParts" in log_file.read_text(encoding="utf-8")


def run_harness(level: str, extra_args: list[str] | None = None) -> str:
    """Run the harness script with the specified log level and return stdout."""
    cmd: list[str] = [sys.executable, str(HARNESS_SCRIPT), "--level", level]
    if extra_args:
        cmd.extend(extra_args)

    # Ensure we use the local ryan_library, not an installed one
    env: dict[str, str] = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT)

    result: subprocess.CompletedProcess[str] = subprocess.run(
        cmd, capture_output=True, text=True, cwd=REPO_ROOT, env=env, timeout=60, check=False
    )
    if result.returncode != 0:
        print(f"Command failed: {cmd}")
        print(result.stderr)
    result.check_returncode()
    return result.stdout


def test_logging_info_level() -> None:
    """Verify that INFO level does not show DEBUG logs."""
    output: str = run_harness(level="INFO")
    assert "Completed processing of NMX file" in output
    assert "Starting NMX data extraction and transformation" not in output


def test_logging_debug_level() -> None:
    """Verify that DEBUG level shows DEBUG logs."""
    output: str = run_harness(level="DEBUG")
    # Both fixture files run in serial and parallel; startup diagnostics can
    # differ with scheduling, but all four per-file processing records must arrive.
    assert output.count("Completed processing of NMX file") == 4
    assert output.count("Starting NMX data extraction and transformation") == 4
    assert output.count("rows processed=") == 4


def test_logging_warning_level() -> None:
    """Verify that WARNING level suppresses INFO logs."""
    output: str = run_harness(level="WARNING")
    # INFO logs should be missing
    assert "Completed processing of NMX file" not in output
    assert "Starting NMX data extraction and transformation" not in output
    # But we don't have explicit warnings in the normal flow, so just ensuring absence of INFO is good.


def test_logging_threaded() -> None:
    """Verify that threaded execution works and logs correctly."""
    output: str = run_harness(level="INFO", extra_args=["--threaded", "--no-parallel"])
    assert "=== Multithreaded run ===" in output
    assert "Completed processing of NMX file" in output
    assert "rows processed=" in output


if __name__ == "__main__":
    try:
        test_logging_info_level()
        print("INFO level test passed.")
        test_logging_debug_level()
        print("DEBUG level test passed.")
        test_logging_warning_level()
        print("WARNING level test passed.")
        test_logging_threaded()
        print("Threaded run test passed.")
    except Exception as e:
        print(f"Test failed: {e}")
        sys.exit(1)
