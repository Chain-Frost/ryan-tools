"""Check the installed Ryan Tools consumers across the canonical PyRORB API boundary."""

from __future__ import annotations

import argparse
import importlib
import importlib.metadata
from collections.abc import Callable
from decimal import Decimal
from functools import partial
from pathlib import Path
from sysconfig import get_path
from tempfile import TemporaryDirectory

import ryan_library
from ryan_library.functions.RORB._pyrorb import PyRorbCompatibilityError
from ryan_library.functions.RORB.read_rorb_files import parse_batch_output, read_hydrograph_csv
from ryan_library.functions.RORB.storm_files import ConversionError, RainfallSeries, build_stm
from ryan_library.mcp.rorb import inspect_rorb_file


def require_installed_below(module_file: str | None, expected_root: Path, package: str) -> None:
    """Require an imported package to resolve below the isolated install root."""
    if module_file is None or not Path(module_file).resolve().is_relative_to(expected_root):
        msg = f"{package} resolved outside the expected install root: {module_file}"
        raise RuntimeError(msg)


def check_installed_rorb_readers(expected_root: Path) -> None:
    """Verify the six compatibility modules and canonical dependency are installed together."""
    version = importlib.metadata.version("pyrorb")
    for module_name in (
        "associations",
        "output_reader",
        "parameter_reader",
        "reader_types",
        "readers",
        "result_readers",
    ):
        legacy = importlib.import_module(f"ryan_library.functions.RORB.{module_name}")
        canonical = importlib.import_module(f"pyrorb.rorb_readers.{module_name}")
        require_installed_below(legacy.__file__, expected_root, legacy.__name__)
        require_installed_below(canonical.__file__, expected_root, canonical.__name__)
        names = [name for name in vars(legacy) if not name.startswith("_")]
        if not names or any(getattr(legacy, name) is not getattr(canonical, name) for name in names):
            msg = f"Installed RORB compatibility exports differ from canonical PyRORB: {module_name}"
            raise RuntimeError(msg)
    print(f"Installed PyRORB {version} reader origin and compatibility exports verified.")


def _expect_error(operation: Callable[[], object], error: type[Exception], message: str, detail: str = "") -> None:
    try:
        operation()
    except error as exc:
        if message in str(exc) and detail in str(exc):
            return
        msg = f"Unexpected error: {exc}"
        raise RuntimeError(msg) from exc
    msg = f"Expected {error.__name__}: {message}"
    raise RuntimeError(msg)


def _check_unavailable(expected_root: Path) -> None:
    distribution = importlib.metadata.distribution("pyrorb")
    require_installed_below(str(distribution.locate_file("")), expected_root, "PyRORB distribution")
    upgrade_command = "python -m pip install --upgrade pyrorb"
    with TemporaryDirectory() as directory:
        missing = Path(directory) / "missing"
        for operation in (parse_batch_output, read_hydrograph_csv):
            _expect_error(partial(operation, missing), PyRorbCompatibilityError, upgrade_command, distribution.version)
        _expect_error(
            lambda: build_stm("Test", RainfallSeries("TP01", 0.5, (5.0,))),
            ConversionError,
            upgrade_command,
            distribution.version,
        )
        if upgrade_command not in inspect_rorb_file(str(missing)).get("error", ""):
            msg = "MCP reader did not report the upgrade command."
            raise RuntimeError(msg)
    print(f"Installed PyRORB {distribution.version} rejected with an actionable diagnostic.")


_BATCH = (
    "RORBWin Batch Run Summary\nProgram version 6.45\n"
    "Parameters: kc = 10 m = 0.8\n"
    "Loss parameters Initial loss (mm) Cont. loss (mm/h)\n20 2\n"
    "Peak Description\n01 Calculated hydrograph: Outlet\n\n"
    " Run Duration AEP TPat Rain(mm) ARF Peak0001\n"
    "1 24 hour 20% 2 100 0.9 12\nRun, Representative hydrograph\n1 dur24hour_aep20tp2.out\n"
    "Elapsed Run Time (hh:mm:ss) = 00:00:01\n"
)
_CSV = (
    "RORBWin CSV Output File\n"
    "Refer output file for complete listing of inputs and outputs: aep20_du24hourtp2.out\n"
    "Inc,Time (hrs),Calculated hydrograph: Outlet\n"
    "0,0,0\n1,1,12\n2,2,0\n"
)


def _check_supported(expected_root: Path) -> None:
    from pyrorb import rorb_codec, rorb_model

    require_installed_below(rorb_codec.__file__, expected_root, rorb_codec.__name__)
    require_installed_below(rorb_model.__file__, expected_root, rorb_model.__name__)
    check_installed_rorb_readers(expected_root)
    with TemporaryDirectory() as directory:
        batch = Path(directory) / "model_batch.out"
        hydrograph = Path(directory) / "aep20_du24hourtp2.csv"
        batch.write_text(_BATCH, encoding="utf-8")
        hydrograph.write_text(_CSV, encoding="utf-8")
        parsed_batch = parse_batch_output(batch)
        if len(parsed_batch) != 1 or parsed_batch["kc"].tolist() != [10.0]:
            msg = "Unexpected values from the installed batch adapter."
            raise RuntimeError(msg)
        parsed_csv = read_hydrograph_csv(hydrograph)
        if parsed_csv["Time (hrs)"].tolist() != [0, 1, 2] or parsed_csv.iloc[:, 1].tolist() != [0, 12, 0]:
            msg = "Unexpected values from the installed CSV adapter."
            raise RuntimeError(msg)
        batch.write_text(_BATCH.replace("0.9 12", "0.9 NaN"), encoding="utf-8")
        hydrograph.write_text(_CSV.replace("1,1,12", "1,1,NaN"), encoding="utf-8")
        _expect_error(lambda: parse_batch_output(batch), ValueError, "Invalid or unsupported RORB batch output")
        _expect_error(lambda: read_hydrograph_csv(hydrograph), ValueError, "Invalid or unsupported RORB hydrograph")

    text = build_stm("Test", RainfallSeries("TP01", 0.5, (5.0, 0.0, 10.0)), run_increments=5)
    model = rorb_codec.parse_direct_design_stm(text.encode("utf-8")).model
    if (
        model.timestep_hours != Decimal("0.5")
        or model.interval_depths_mm != (Decimal(5), Decimal(0), Decimal(10))
        or model.calculation_increments != 5
    ):
        msg = "Unexpected clock, depth or run length from the installed STM adapter."
        raise RuntimeError(msg)
    _expect_error(
        lambda: build_stm("Bad\ttitle", RainfallSeries("TP01", 0.5, (5.0,))),
        ConversionError,
        "title",
    )
    print("Installed batch, CSV and direct STM valid and malformed inputs verified.")


def main() -> None:
    """Verify the selected API outcome against the installed distributions."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expect-unavailable", action="store_true", help="Expect the pre-namespace diagnostic.")
    args = parser.parse_args()
    expected_root = Path(get_path("purelib")).resolve()
    require_installed_below(ryan_library.__file__, expected_root, "Ryan Tools")
    if args.expect_unavailable:
        _check_unavailable(expected_root)
    else:
        _check_supported(expected_root)


if __name__ == "__main__":
    main()
