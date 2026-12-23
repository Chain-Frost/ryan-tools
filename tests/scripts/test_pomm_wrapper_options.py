"""Exercise editable text settings and enum-valued CLI overrides in copied scripts."""

import runpy
import sys
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from ryan_library.functions import ensemble_settings as params
from ryan_library.functions import wrapper_utils
from ryan_library.orchestrators.tuflow import pomm_max_items

SCRIPT_DIRECTORY = Path(__file__).absolute().parents[2] / "ryan-scripts/TUFLOW-python/po_and_timeseries"


@pytest.mark.parametrize("cli_override", [False, True])
def test_copied_mean_wrapper_passes_the_selected_policies(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cli_override: bool
) -> None:
    source = SCRIPT_DIRECTORY / "create_pomm_mean_peak_report.py"
    copied = tmp_path / source.name
    source_text = (
        source.read_text(encoding="utf-8")
        .replace("params.MEAN.NEAREST_LOWER", '"at_or_below"')
        .replace("params.RANK.REPRESENTATIVE", '"statistic"')
    )
    copied.write_text(source_text, encoding="utf-8")
    argv = [str(copied), "--no-pause"]
    if cli_override:
        argv.extend(
            [
                "--mean-representative",
                "NEAREST_UPPER",
                "--critical-ranking",
                "representative",
                "--expected-tps",
                "TP01",
                "TP02",
            ]
        )
    monkeypatch.setattr(sys, "argv", argv)
    monkeypatch.setattr(wrapper_utils, "change_working_directory", Mock(return_value=True))
    with patch.object(pomm_max_items, "export_mean_peak_report", return_value=True) as workflow:
        with pytest.raises(SystemExit) as exited:
            runpy.run_path(str(copied), run_name="__main__")
    assert exited.value.code == 0
    assert workflow.call_args.kwargs["expected_tps"] == (["TP01", "TP02"] if cli_override else None)
    assert workflow.call_args.kwargs["mean_representative"] is (
        params.MEAN.NEAREST_UPPER if cli_override else params.MEAN.AT_OR_BELOW
    )
    assert workflow.call_args.kwargs["critical_ranking"] is (
        params.RANK.REPRESENTATIVE if cli_override else params.RANK.STATISTIC
    )


@pytest.mark.parametrize("cli_override", [False, True])
def test_copied_median_wrapper_passes_the_selected_rank(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cli_override: bool
) -> None:
    source = SCRIPT_DIRECTORY / "create_pomm_median_peak_report.py"
    copied = tmp_path / source.name
    source_text = source.read_text(encoding="utf-8").replace("params.MIDDLE.UPPER_MIDDLE", '"lower_middle"')
    copied.write_text(source_text, encoding="utf-8")
    argv = [str(copied), "--no-pause"]
    if cli_override:
        argv.extend(["--median-rank", "UPPER_MIDDLE"])
    monkeypatch.setattr(sys, "argv", argv)
    monkeypatch.setattr(wrapper_utils, "change_working_directory", Mock(return_value=True))
    with patch.object(pomm_max_items, "export_median_peak_report", return_value=True) as workflow:
        with pytest.raises(SystemExit) as exited:
            runpy.run_path(str(copied), run_name="__main__")
    assert exited.value.code == 0
    assert workflow.call_args.kwargs["median_rank"] is (
        params.MIDDLE.UPPER_MIDDLE if cli_override else params.MIDDLE.LOWER_MIDDLE
    )


def test_unknown_median_rank_fails_at_argument_parsing(monkeypatch: pytest.MonkeyPatch) -> None:
    script = SCRIPT_DIRECTORY / "create_pomm_median_peak_report.py"
    monkeypatch.setattr(sys, "argv", [str(script), "--median-rank", "midpoint", "--no-pause"])
    with patch.object(pomm_max_items, "export_median_peak_report") as workflow:
        with pytest.raises(SystemExit) as exited:
            runpy.run_path(str(script), run_name="__main__")
    assert exited.value.code == 2
    workflow.assert_not_called()
