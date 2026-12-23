"""Focused editable/CLI propagation and path-base checks for six result wrappers."""

from __future__ import annotations

import argparse
import importlib.util
import runpy
import sys
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import cast
from unittest.mock import Mock

import pytest

from ryan_library.functions import ensemble_settings as params
from ryan_library.functions.wrapper_utils import parse_common_cli_arguments
from ryan_library.orchestrators.tuflow import tuflow_culverts_mean

ROOT = Path(__file__).absolute().parents[3] / "ryan-scripts" / "TUFLOW-python"
WRAPPERS = (
    ("culvert_results/combine_culvert_maximums.py", "combine_culvert_maximums", "merge"),
    ("culvert_results/combine_culvert_timeseries.py", "combine_culvert_timeseries", "merge"),
    ("culvert_results/create_mean_culvert_peak_report.py", "run_culvert_mean_report", "mean"),
    ("culvert_results/create_median_culvert_peak_report.py", "run_culvert_median_report", "mean"),
    ("po_and_timeseries/combine_po_results.py", "combine_po_results", "po"),
    ("po_and_timeseries/combine_pomm_results.py", "combine_pomm_results", "po"),
)


def _load_wrapper(path: str) -> ModuleType:
    source = ROOT / path
    spec = importlib.util.spec_from_file_location("dashboard_wrapper_" + source.stem, source)
    if spec is None or spec.loader is None:
        msg = f"Cannot import wrapper {source}"
        raise RuntimeError(msg)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(("path", "entry", "kind"), WRAPPERS)
def test_result_wrapper_passes_effective_options_and_paths_without_chdir_leak(
    path: str,
    entry: str,
    kind: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _load_wrapper(path)
    job = tmp_path / "model"
    monkeypatch.chdir(tmp_path)

    def change_directory(*, target_dir: Path) -> bool:
        assert target_dir == job.absolute()
        return True

    monkeypatch.setattr(module, "change_working_directory", change_directory)
    worker = Mock(return_value=True)
    monkeypatch.setattr(module, entry, worker)
    main = cast("Callable[..., int]", module.main)
    extras: dict[str, object] = {}
    if kind == "merge":
        extras["output_directory"] = Path("exports")
        extras["export_mode"] = "both"
    elif kind == "mean":
        extras["export_raw"] = True
    else:
        extras["export_mode"] = "parquet"
    assert (
        main(
            working_directory=job,
            paths_to_process=(Path("inputs"),),
            locations_to_include=("Loc1",),
            include_data_types=("PO",),
            use_live_dashboard=False,
            live_refresh_per_second=0.5,
            live_max_rows=2,
            console_log_level="DEBUG",
            log_file=Path("logging/detail.log"),
            file_log_level="TRACE",
            **extras,
        )
        == 0
    )
    kwargs = worker.call_args.kwargs
    assert kwargs["paths_to_process"] == [job / "inputs"]
    assert kwargs["locations_to_include"] == ("Loc1",)
    assert kwargs["use_live_dashboard"] is False
    assert kwargs["live_refresh_per_second"] == 0.5
    assert kwargs["live_max_rows"] == 2
    assert kwargs["log_file"] == str(job / "logging" / "detail.log")
    assert kwargs["file_log_level"] == "TRACE"
    if kind == "merge":
        assert kwargs["output_dir"] == job / "exports"
        assert kwargs["export_mode"] == "both"
    elif kind == "mean":
        assert kwargs["script_directory"] == job
        assert kwargs["export_raw"] is True
    else:
        assert kwargs["export_mode"] == "parquet"

    worker.return_value = False
    assert main(working_directory=job, use_live_dashboard=False) == 1
    worker.side_effect = OSError("synthetic exporter failure")
    assert main(working_directory=job, use_live_dashboard=False) == 1
    worker.side_effect = None
    worker.reset_mock()
    assert main(working_directory=job, live_refresh_per_second=0) == 1
    worker.assert_not_called()


@pytest.mark.parametrize(("path", "entry", "kind"), WRAPPERS)
def test_result_wrapper_snapshots_edited_list_defaults_and_clears_locations(
    path: str,
    entry: str,
    kind: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _load_wrapper(path)
    job = tmp_path / "model"
    monkeypatch.chdir(tmp_path)
    roots = [Path("second"), Path("first")]
    locations = ["Loc2", "Loc1"]
    data_types = ["POMM", "PO"]
    monkeypatch.setattr(module, "PATHS_TO_PROCESS", roots)
    monkeypatch.setattr(module, "LOCATIONS_TO_INCLUDE", locations)
    data_type_setting = "INCLUDED_DATA_TYPES" if kind == "mean" else "INCLUDE_DATA_TYPES"
    monkeypatch.setattr(module, data_type_setting, data_types)
    monkeypatch.setattr(module, "change_working_directory", Mock(return_value=True))
    worker = Mock(return_value=True)
    monkeypatch.setattr(module, entry, worker)
    main = cast("Callable[..., int]", module.main)

    assert main(working_directory=job, use_live_dashboard=False) == 0
    recorded = worker.call_args.kwargs
    expected_paths = [job / "second", job / "first"]
    expected_types = ("POMM", "PO") if kind == "mean" else ["POMM", "PO"]
    assert recorded["paths_to_process"] == expected_paths
    assert recorded["locations_to_include"] == ("Loc2", "Loc1")
    assert recorded["include_data_types"] == expected_types

    # Later project edits must not alter the values already passed to a worker.
    roots[:] = [Path("later")]
    locations[:] = ["Later"]
    data_types[:] = ["RLL_Qmx"]
    assert recorded["paths_to_process"] == expected_paths
    assert recorded["locations_to_include"] == ("Loc2", "Loc1")
    assert recorded["include_data_types"] == expected_types

    # An explicit empty CLI selection clears an edited include-list to mean all.
    assert main(working_directory=job, locations_to_include=(), use_live_dashboard=False) == 0
    assert worker.call_args.kwargs["locations_to_include"] is None
    assert worker.call_args.kwargs["paths_to_process"] == [job / "later"]
    assert worker.call_args.kwargs["include_data_types"] == (("RLL_Qmx",) if kind == "mean" else ["RLL_Qmx"])


@pytest.mark.parametrize(("path", "entry", "kind"), WRAPPERS)
def test_result_wrapper_defaults_to_pause_with_only_no_pause_override(
    path: str,
    entry: str,
    kind: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    del entry, kind
    module = _load_wrapper(path)
    parse = cast("Callable[[], argparse.Namespace]", module._parse_cli_arguments)
    assert module.PAUSE_ON_FINISH is True

    # The CLI does not override the editable pause default when omitted.
    monkeypatch.setattr(sys, "argv", ["wrapper.py"])
    default_options = parse_common_cli_arguments(parse())
    assert default_options.pause_on_finish is None
    assert default_options.no_pause is False

    # The only pause-related CLI option disables the ordinary interactive wait.
    monkeypatch.setattr(sys, "argv", ["wrapper.py", "--no-pause"])
    no_pause_options = parse_common_cli_arguments(parse())
    assert no_pause_options.pause_on_finish is False
    assert no_pause_options.no_pause is True

    # A redundant positive --pause flag is not part of this wrapper contract.
    monkeypatch.setattr(sys, "argv", ["wrapper.py", "--pause"])
    with pytest.raises(SystemExit) as error:
        parse()
    assert error.value.code == 2


@pytest.mark.parametrize(("path", "entry", "kind"), WRAPPERS)
def test_result_wrapper_expands_home_before_working_directory(
    path: str,
    entry: str,
    kind: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _load_wrapper(path)
    home = tmp_path / "home"
    job = tmp_path / "job"
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(module, "change_working_directory", Mock(return_value=True))
    worker = Mock(return_value=True)
    monkeypatch.setattr(module, entry, worker)
    main = cast("Callable[..., int]", module.main)
    extras = {"output_directory": Path("~/exports")} if kind == "merge" else {}
    assert (
        main(working_directory=job, paths_to_process=(Path("~/inputs"),), log_file=Path("~/detail.log"), **extras) == 0
    )
    assert worker.call_args.kwargs["paths_to_process"] == [home / "inputs"]
    assert worker.call_args.kwargs["log_file"] == str(home / "detail.log")
    if kind == "merge":
        assert worker.call_args.kwargs["output_dir"] == home / "exports"


@pytest.mark.parametrize(("path", "entry", "kind"), WRAPPERS)
def test_result_wrapper_configuration_error_does_not_change_directory(
    path: str,
    entry: str,
    kind: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    del kind
    module = _load_wrapper(path)
    change_directory = Mock(return_value=True)
    worker = Mock(return_value=True)
    monkeypatch.setattr(module, "change_working_directory", change_directory)
    monkeypatch.setattr(module, entry, worker)
    main = cast("Callable[..., int]", module.main)
    assert main(working_directory=tmp_path, live_max_rows=0) == 1
    change_directory.assert_not_called()
    worker.assert_not_called()


@pytest.mark.parametrize(
    ("path", "entry", "paths_key"),
    [
        ("po_and_timeseries/check_po_timeseries_peaks.py", "check_po_timeseries_peaks", "paths_to_process"),
        ("po_and_timeseries/check_timeseries_stability.py", "check_timeseries_stability", "paths_to_process"),
        ("po_and_timeseries/calculate_po_closure_durations.py", "run_closure_durations", "paths"),
    ],
)
def test_report_relative_working_directory_is_not_applied_twice(
    path: str,
    entry: str,
    paths_key: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _load_wrapper(path)
    job = tmp_path / "job"
    job.mkdir()
    monkeypatch.chdir(tmp_path)
    worker = Mock(return_value=None)
    monkeypatch.setattr(module, entry, worker)
    main = cast("Callable[..., int]", module.main)
    assert main(working_directory=Path("job")) == 0
    assert worker.call_args.kwargs[paths_key] == [job]
    monkeypatch.chdir(tmp_path)
    assert main(working_directory=Path("job"), paths_to_process=(Path("results"),)) == 0
    assert worker.call_args.kwargs[paths_key] == [job / "results"]


def test_log_summary_expands_home_for_working_directory_and_log(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _load_wrapper("log_processing/create_log_summary_report.py")
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.setenv("HOME", str(tmp_path))
    change_directory = Mock(return_value=True)
    worker = Mock(return_value=True)
    monkeypatch.setattr(module, "change_working_directory", change_directory)
    monkeypatch.setattr(module, "create_log_summary_report", worker)
    main = cast("Callable[..., int]", module.main)
    assert main(working_directory=Path("~/job"), log_file=Path("~/detail.log")) == 0
    change_directory.assert_called_once_with(target_dir=tmp_path / "job")
    assert worker.call_args.kwargs["log_file"] == str(tmp_path / "detail.log")


def test_culvert_mean_wrapper_normalises_editable_text_and_checks_bad_choices(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    module = _load_wrapper("culvert_results/create_mean_culvert_peak_report.py")
    worker = Mock(return_value=True)
    change_directory = Mock(return_value=True)
    monkeypatch.setattr(module, "run_culvert_mean_report", worker)
    monkeypatch.setattr(module, "change_working_directory", change_directory)
    monkeypatch.setattr(module, "MEAN_REPRESENTATIVE", "AT_OR_BELOW")
    monkeypatch.setattr(module, "CRITICAL_RANKING", "representative")
    main = cast("Callable[..., int]", module.main)

    assert main(working_directory=tmp_path) == 0
    assert worker.call_args.kwargs["mean_representative"] is params.MEAN.AT_OR_BELOW
    assert worker.call_args.kwargs["critical_ranking"] is params.RANK.REPRESENTATIVE
    assert main(working_directory=tmp_path, mean_representative=params.MEAN.NEAREST_UPPER) == 0
    assert worker.call_args.kwargs["mean_representative"] is params.MEAN.NEAREST_UPPER

    worker.reset_mock()
    change_directory.reset_mock()
    monkeypatch.setattr(module, "MEAN_REPRESENTATIVE", "unavailable")
    assert main(working_directory=tmp_path) == 1
    assert "unavailable" in capsys.readouterr().err
    worker.assert_not_called()
    change_directory.assert_not_called()


@pytest.mark.parametrize(
    ("script_name", "entry", "arguments", "expected"),
    [
        (
            "create_mean_culvert_peak_report.py",
            "run_culvert_mean_report",
            ["--mean-representative", "at_or_above", "--critical-ranking", "representative"],
            {"mean_representative": params.MEAN.AT_OR_ABOVE, "critical_ranking": params.RANK.REPRESENTATIVE},
        ),
        (
            "create_median_culvert_peak_report.py",
            "run_culvert_median_report",
            ["--median-rank", "lower_middle"],
            {"median_rank": params.MIDDLE.LOWER_MIDDLE},
        ),
    ],
)
def test_culvert_cli_passes_explicit_choices(
    script_name: str,
    entry: str,
    arguments: list[str],
    expected: dict[str, object],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = ROOT / "culvert_results" / script_name
    worker = Mock(return_value=True)
    monkeypatch.setattr(tuflow_culverts_mean, entry, worker)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", [str(source), "--working-directory", str(tmp_path), "--no-pause", *arguments])
    with pytest.raises(SystemExit) as error:
        runpy.run_path(str(source), run_name="__main__")
    assert error.value.code == 0
    for option, choice in expected.items():
        assert worker.call_args.kwargs[option] is choice
