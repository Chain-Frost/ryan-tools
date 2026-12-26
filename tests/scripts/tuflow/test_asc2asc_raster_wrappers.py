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


@pytest.mark.parametrize("statistic", ["mean", "median"])
@pytest.mark.parametrize(
    ("flags", "expected"),
    [((), True), (("--source",), True), (("--no-source",), False)],
)
def test_source_output_default_and_cli_override(
    statistic: str,
    flags: tuple[str, ...],
    expected: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _load_script(f"run_asc_to_asc_{statistic}_then_maximum.py")
    captured: dict[str, object] = {}

    def workflow(**kwargs: object) -> int:
        captured.update(kwargs)
        return 0

    monkeypatch.setattr(module, "run_stat_then_max_workflow", workflow)
    monkeypatch.setattr(sys, "argv", ["wrapper", *flags, "--no-pause"])
    monkeypatch.chdir(tmp_path)
    options = module._parse_cli_arguments()
    assert module.WRITE_SOURCE_RASTERS is True
    assert module.main(working_directory=tmp_path, write_source=options.write_source) == 0
    assert captured["write_source"] is expected


@pytest.mark.parametrize("statistic", ["mean", "median"])
def test_source_cli_can_override_edited_false_default(
    statistic: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _load_script(f"run_asc_to_asc_{statistic}_then_maximum.py")
    captured: dict[str, object] = {}

    def workflow(**kwargs: object) -> int:
        captured.update(kwargs)
        return 0

    monkeypatch.setattr(module, "run_stat_then_max_workflow", workflow)
    monkeypatch.setattr(module, "WRITE_SOURCE_RASTERS", False)
    monkeypatch.chdir(tmp_path)
    for flags, expected in [((), False), (("--source",), True)]:
        monkeypatch.setattr(sys, "argv", ["wrapper", *flags, "--no-pause"])
        options = module._parse_cli_arguments()
        assert module.main(working_directory=tmp_path, write_source=options.write_source) == 0
        assert captured["write_source"] is expected


@pytest.mark.parametrize("statistic", ["mean", "median"])
@pytest.mark.parametrize(
    ("edited_default", "flags", "expected"),
    [
        (False, (), False),
        (False, ("--allow-incomplete-tp-bins",), True),
        (False, ("--no-allow-incomplete-tp-bins",), False),
        (True, (), True),
        (True, ("--no-allow-incomplete-tp-bins",), False),
    ],
)
def test_incomplete_tp_override_defaults_and_cli_precedence(
    statistic: str,
    edited_default: bool,
    flags: tuple[str, ...],
    expected: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _load_script(f"run_asc_to_asc_{statistic}_then_maximum.py")
    assert module.ALLOW_INCOMPLETE_TP_BINS is False
    captured: dict[str, object] = {}

    def workflow(**kwargs: object) -> int:
        captured.update(kwargs)
        return 0

    monkeypatch.setattr(module, "run_stat_then_max_workflow", workflow)
    monkeypatch.setattr(module, "ALLOW_INCOMPLETE_TP_BINS", edited_default)
    monkeypatch.setattr(sys, "argv", ["wrapper", *flags, "--no-pause"])
    monkeypatch.chdir(tmp_path)
    options = module._parse_cli_arguments()

    assert module.main(working_directory=tmp_path, allow_incomplete_tp_bins=options.allow_incomplete_tp_bins) == 0
    assert captured["allow_incomplete_tp_bins"] is expected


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


@pytest.mark.parametrize("wrapper", ["run_asc_to_asc_mean_then_maximum.py", "run_asc_to_asc_median_then_maximum.py"])
def test_performance_cli_preserves_zero_and_false_overrides(
    wrapper: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = _load_script(wrapper)
    assert module.WRITE_SOURCE_RASTERS is True
    monkeypatch.setattr(module, "VSI_CACHE_MB", 16)
    monkeypatch.setattr(module, "REPORT_PHASE_TIMINGS", True)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            wrapper,
            "--workers",
            "12",
            "--cache-mb",
            "64",
            "--chunk-mb",
            "128",
            "--memory-budget-mb",
            "2048",
            "--gdal-threads",
            "2",
            "--vsi-cache-mb",
            "0",
            "--no-report-phases",
        ],
    )
    options = module._parse_cli_arguments()
    assert (options.workers, options.cache_mb, options.chunk_mb) == (12, 64, 128)
    assert (options.memory_budget_mb, options.gdal_threads, options.vsi_cache_mb) == (2048, 2, 0)
    assert options.report_phases is False
    received: dict[str, object] = {}

    def capture_workflow(**kwargs: object) -> int:
        received.update(kwargs)
        return 0

    monkeypatch.setattr(module, "run_stat_then_max_workflow", capture_workflow)
    monkeypatch.chdir(tmp_path)
    assert (
        module.main(
            working_directory=tmp_path,
            workers=options.workers,
            cache_mb=options.cache_mb,
            chunk_mb=options.chunk_mb,
            memory_budget_mb=options.memory_budget_mb,
            gdal_threads=options.gdal_threads,
            vsi_cache_mb=options.vsi_cache_mb,
            report_phases=options.report_phases,
        )
        == 0
    )
    assert received["write_source"] is True
    assert received["vsi_cache_mb"] == 0
    assert received["report_phases"] is False
    assert received["workers"] == 12
    assert received["cache_mb"] == 64
    assert received["chunk_mb"] == 128
    assert received["memory_budget_mb"] == 2048
    assert received["gdal_threads"] == 2


@pytest.mark.parametrize("statistic", ["mean", "median"])
@pytest.mark.parametrize(
    ("edited", "flag", "expected"),
    [
        (False, None, False),
        (False, "--normalize-raster-row-direction", True),
        (True, "--no-normalize-raster-row-direction", False),
    ],
)
def test_row_direction_cli_precedence(
    statistic: str, edited: bool, flag: str | None, expected: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = _load_script(f"run_asc_to_asc_{statistic}_then_maximum.py")
    received: dict[str, object] = {}

    def workflow(**kwargs: object) -> int:
        received.update(kwargs)
        return 0

    assert module.NORMALIZE_RASTER_ROW_DIRECTION is False
    monkeypatch.setattr(module, "NORMALIZE_RASTER_ROW_DIRECTION", edited)
    monkeypatch.setattr(module, "run_stat_then_max_workflow", workflow)
    monkeypatch.setattr(sys, "argv", ["wrapper", *([flag] if flag else [])])
    monkeypatch.chdir(tmp_path)
    options = module._parse_cli_arguments()
    assert (
        module.main(working_directory=tmp_path, normalize_raster_row_direction=options.normalize_raster_row_direction)
        == 0
    )
    assert received["normalize_raster_row_direction"] is expected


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
