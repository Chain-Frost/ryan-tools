"""Dry-run the ASC-to-ASC wrappers against the synthetic TUFLOW layouts."""

# pyright: reportUnknownVariableType=false, reportUnknownMemberType=false, reportUnknownArgumentType=false, reportAttributeAccessIssue=false

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType
from unittest.mock import Mock

import pytest

from ryan_library.functions import ensemble_settings as params

SCRIPTS_DIRECTORY = Path(__file__).parents[3] / "ryan-scripts" / "TUFLOW-python" / "raster_processing"


def _load_script(filename: str) -> ModuleType:
    script = SCRIPTS_DIRECTORY / filename
    module_name = f"{script.stem}_wrapper_test"
    spec = importlib.util.spec_from_file_location(module_name, script)
    if spec is None or spec.loader is None:
        msg = f"Unable to load {script}"
        raise ImportError(msg)
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    "wrapper",
    [
        "run_asc_to_asc_mean_then_maximum.py",
        "run_asc_to_asc_median_then_maximum.py",
    ],
)
@pytest.mark.parametrize(
    ("cli_flag", "expected"),
    [("", None), ("--source", True), ("--no-source", False)],
)
def test_stat_then_max_source_defaults_and_cli_overrides(
    wrapper: str, cli_flag: str, expected: bool | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = _load_script(wrapper)
    assert module.WRITE_SOURCE_RASTERS is True
    monkeypatch.setattr(sys, "argv", [wrapper, *([cli_flag] if cli_flag else [])])
    assert module._parse_cli_arguments().write_source is expected


@pytest.mark.parametrize(
    ("setting", "text", "flag", "dispatch"),
    [
        (params.RASTER.ASC_TO_ASC, "asc_to_asc", "ARITHMETIC", "arithmetic"),
        ("closest_source", "closest_source", "ASC_TO_ASC", "asc_to_asc"),
    ],
)
def test_raster_mean_accepts_text_and_enum_with_cli_override(
    setting: params.RasterMean,
    text: str,
    flag: str,
    dispatch: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _load_script("run_asc_to_asc_mean_then_maximum.py")
    run = Mock(return_value=0)
    monkeypatch.setattr(module, "run_stat_then_max_workflow", run)
    monkeypatch.setattr(module, "MEAN_VALUE_METHOD", setting)
    monkeypatch.chdir(tmp_path)

    assert module.main(working_directory=tmp_path, dry_run=True) == 0
    assert run.call_args.kwargs["mean_value_method"] == text

    monkeypatch.setattr(sys, "argv", ["mean", "--mean-value-method", flag])
    cli_options = module._parse_cli_arguments()
    assert module.main(working_directory=tmp_path, mean_value_method=cli_options.mean_value_method) == 0
    assert run.call_args.kwargs["mean_value_method"] == dispatch


@pytest.mark.parametrize(
    ("setting", "statistic", "flag", "dispatch"),
    [
        (params.MIDDLE.UPPER_MIDDLE, "median", "LOWER_MIDDLE", "median_lower"),
        ("lower_middle", "median_lower", "UPPER_MIDDLE", "median"),
    ],
)
def test_raster_median_accepts_text_and_enum_with_cli_override(
    setting: params.MedianRank,
    statistic: str,
    flag: str,
    dispatch: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _load_script("run_asc_to_asc_median_then_maximum.py")
    run = Mock(return_value=0)
    monkeypatch.setattr(module, "run_stat_then_max_workflow", run)
    monkeypatch.setattr(module, "MEDIAN_RANK", setting)
    monkeypatch.chdir(tmp_path)

    assert module.main(working_directory=tmp_path, dry_run=True) == 0
    assert run.call_args.kwargs["first_stage_statistic"] == statistic

    monkeypatch.setattr(sys, "argv", ["median", "--median-rank", flag])
    cli_options = module._parse_cli_arguments()
    assert module.main(working_directory=tmp_path, median_rank=cli_options.median_rank) == 0
    assert run.call_args.kwargs["first_stage_statistic"] == dispatch


def test_max_search_wrapper_dry_run_uses_configured_fixture_layout(
    raster_test_data: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    search_root = raster_test_data / "tuflow_statistics" / "max_search"
    module = _load_script("run_asc_to_asc_maximum_searches.py")
    monkeypatch.chdir(search_root)

    result = module.main(
        working_directory=search_root,
        workers=1,
        dry_run=True,
        use_live_dashboard=False,
    )

    assert result == 0


def test_mean_then_max_wrapper_dry_run_supports_nested_plus_names(
    raster_test_data: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    search_root = raster_test_data / "tuflow_statistics" / "mean_then_max"
    module = _load_script("run_asc_to_asc_mean_then_maximum.py")
    monkeypatch.chdir(search_root)

    assert module.MEAN_VALUE_METHOD == "asc_to_asc"

    result = module.main(
        working_directory=search_root,
        workers=1,
        dry_run=True,
        strict=True,
        write_source=True,
        use_live_dashboard=False,
    )

    assert result == 0


def test_median_then_max_wrapper_dry_run_supports_nested_plus_names(
    raster_test_data: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    search_root = raster_test_data / "tuflow_statistics" / "mean_then_max"
    module = _load_script("run_asc_to_asc_median_then_maximum.py")
    monkeypatch.chdir(search_root)

    result = module.main(
        working_directory=search_root,
        workers=1,
        dry_run=True,
        strict=True,
        write_source=True,
        use_live_dashboard=False,
    )

    assert result == 0


@pytest.mark.parametrize("preset", ["mean", "median"])
def test_raster_ensemble_wrapper_cli_overrides_explicit_defaults(
    preset: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = _load_script(f"run_asc_to_asc_{preset}_then_maximum.py")
    run = Mock(return_value=0)
    monkeypatch.setattr(module, "run_stat_then_max_workflow", run)
    monkeypatch.setattr(module, "STATISTIC", "median_lower")
    monkeypatch.setattr(module, "REPRESENTATIVE", params.REP.AT_OR_BELOW)
    monkeypatch.setattr(module, "CRITICAL_RANKING", "statistic")
    monkeypatch.chdir(tmp_path)

    assert module.main(working_directory=tmp_path) == 0
    assert run.call_args.kwargs["statistic"] == "median_lower"
    assert run.call_args.kwargs["representative"] is params.REP.AT_OR_BELOW
    assert run.call_args.kwargs["critical_ranking"] == "statistic"

    monkeypatch.setattr(
        sys,
        "argv",
        [preset, "--statistic", "MEDIAN", "--representative", "UPPER_MIDDLE", "--critical-ranking", "REPRESENTATIVE"],
    )
    options = module._parse_cli_arguments()
    assert (
        module.main(
            working_directory=tmp_path,
            statistic=options.statistic,
            representative=options.representative,
            critical_ranking=options.critical_ranking,
        )
        == 0
    )
    assert run.call_args.kwargs["statistic"] is params.STAT.MEDIAN
    assert run.call_args.kwargs["representative"] is params.REP.UPPER_MIDDLE
    assert run.call_args.kwargs["critical_ranking"] is params.RANK.REPRESENTATIVE
