"""Closure wrapper settings accept enum members and equivalent text."""

from __future__ import annotations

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
from ryan_library.functions.tuflow.roadway_closure_reports import POAnnualisationOptions
from ryan_library.orchestrators.rorb import closure_durations as rorb_closure
from ryan_library.orchestrators.tuflow import closure_durations as po_closure

SCRIPTS = Path(__file__).absolute().parents[2] / "ryan-scripts"
RORB_SCRIPT = SCRIPTS / "RORB-python" / "RORB-find-closure-durations.py"
PO_SCRIPT = SCRIPTS / "TUFLOW-python" / "po_and_timeseries" / "calculate_po_closure_durations.py"


def _load_wrapper(source: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(source.stem, source)
    if spec is None or spec.loader is None:
        msg = f"Cannot import wrapper {source}"
        raise RuntimeError(msg)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("source", [RORB_SCRIPT, PO_SCRIPT])
@pytest.mark.parametrize("editable_rank", [params.MIDDLE.LOWER_MIDDLE, "lower_middle"], ids=["enum", "text"])
def test_editable_rank_and_explicit_override(
    source: Path, editable_rank: params.MedianRank, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = _load_wrapper(source)
    run = Mock(return_value=True)
    monkeypatch.setattr(module, "run_closure_durations", run)
    monkeypatch.setattr(module, "MEDIAN_RANK", editable_rank)
    monkeypatch.chdir(tmp_path)
    main = cast("Callable[..., int]", module.main)

    assert main(working_directory=tmp_path) == 0
    assert run.call_args.kwargs["median_rank"] is params.MIDDLE.LOWER_MIDDLE
    assert main(working_directory=tmp_path, median_rank="upper_middle") == 0
    assert run.call_args.kwargs["median_rank"] is params.MIDDLE.UPPER_MIDDLE


@pytest.mark.parametrize(("source", "workflow"), [(RORB_SCRIPT, rorb_closure), (PO_SCRIPT, po_closure)])
def test_cli_rank_is_passed_to_the_orchestrator(
    source: Path, workflow: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    run = Mock(return_value=True)
    monkeypatch.setattr(workflow, "run_closure_durations", run)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        sys, "argv", [str(source), "--median-rank", "LOWER_MIDDLE", "--working-directory", str(tmp_path), "--no-pause"]
    )

    with pytest.raises(SystemExit) as exc:
        runpy.run_path(str(source), run_name="__main__")

    assert exc.value.code == 0
    assert run.call_args.kwargs["median_rank"] is params.MIDDLE.LOWER_MIDDLE


@pytest.mark.parametrize(("source", "workflow"), [(RORB_SCRIPT, rorb_closure), (PO_SCRIPT, po_closure)])
def test_cli_independent_options_are_passed_to_the_orchestrator(
    source: Path, workflow: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    run = Mock(return_value=True)
    monkeypatch.setattr(workflow, "run_closure_durations", run)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(source),
            "--statistic",
            "MEDIAN",
            "--representative",
            "at_or_above",
            "--critical-ranking",
            "representative",
            "--working-directory",
            str(tmp_path),
            "--no-pause",
        ],
    )
    with pytest.raises(SystemExit) as exc:
        runpy.run_path(str(source), run_name="__main__")
    assert exc.value.code == 0
    assert run.call_args.kwargs["statistic"] is params.STAT.MEDIAN
    assert run.call_args.kwargs["representative"] is params.REP.AT_OR_ABOVE
    assert run.call_args.kwargs["critical_ranking"] is params.RANK.REPRESENTATIVE


def test_annualisation_statistic_uses_config_default_and_explicit_overrides(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = _load_wrapper(PO_SCRIPT)
    options = POAnnualisationOptions(
        frequency_by_label={"10p": 0.1, "50p": 0.5},
        storm_hours_by_label={"0060m": 1},
        expected_tps=("TP01", "TP02"),
        tp_statistic="upper_median",
        basis="annual_maximum_aep",
        rare_tail_hours=None,
        frequent_zero_cutoff=None,
        method_provenance="test cohort",
    )
    monkeypatch.setattr(module, "ANNUALISATION_OPTIONS", options)
    monkeypatch.setattr(module, "POLICY_DESCRIPTION", "Test interval closure policy")
    run = Mock(return_value=True)
    monkeypatch.setattr(module, "run_closure_durations", run)
    monkeypatch.chdir(tmp_path)
    main = cast("Callable[..., int]", module.main)

    assert main(working_directory=tmp_path, closure_method="linear", thresholds=[10], max_gap_hours=1) == 0
    assert run.call_args.kwargs["interval_options"].annualisation is options
    monkeypatch.setattr(module, "TP_STATISTIC", "median_lower")
    assert main(working_directory=tmp_path, closure_method="linear", thresholds=[10], max_gap_hours=1) == 0
    assert run.call_args.kwargs["interval_options"].annualisation.tp_statistic == "median_lower"
    assert (
        main(
            working_directory=tmp_path,
            closure_method="linear",
            thresholds=[10],
            max_gap_hours=1,
            tp_statistic=params.TP.MEDIAN,
        )
        == 0
    )
    assert run.call_args.kwargs["interval_options"].annualisation.tp_statistic == "median"
    assert options.tp_statistic == "upper_median"

    monkeypatch.setattr(module, "STATISTIC", params.STAT.MEDIAN_UPPER)
    monkeypatch.setattr(module, "REPRESENTATIVE", "none")
    assert (
        main(
            working_directory=tmp_path,
            closure_method="linear",
            thresholds=[10],
            max_gap_hours=1,
            statistic="mean",
        )
        == 0
    )
    policy = run.call_args.kwargs["interval_options"].annualisation.selection_policy()
    assert policy.statistic is params.STAT.MEAN
    assert policy.representative is params.REP.NONE
    assert policy.critical_ranking is params.RANK.STATISTIC
    assert options.statistic is None


@pytest.mark.parametrize(
    "options",
    [
        {"closure_method": "linear", "median_rank": "upper_middle"},
        {"closure_method": "linear", "tp_statistic": "median"},
        {"closure_method": "sampled", "tp_statistic": "median"},
        {"closure_method": "sampled", "median_rank": "typo"},
        {"closure_method": "linear", "representative": "none"},
        {"closure_method": "sampled", "representative": "none", "critical_ranking": "representative"},
    ],
)
def test_irrelevant_or_invalid_po_settings_fail_before_processing(
    options: dict[str, str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    module = _load_wrapper(PO_SCRIPT)
    run = Mock()
    chdir = Mock(return_value=True)
    monkeypatch.setattr(module, "run_closure_durations", run)
    monkeypatch.setattr(module, "change_working_directory", chdir)
    main = cast("Callable[..., int]", module.main)

    assert main(working_directory=tmp_path, thresholds=[10], max_gap_hours=1, **options) == 1
    run.assert_not_called()
    chdir.assert_not_called()
