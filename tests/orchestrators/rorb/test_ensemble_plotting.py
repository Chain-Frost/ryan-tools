"""Run identity must survive both RORB ensemble plotting reductions."""

from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from ryan_library.orchestrators.rorb import ensemble_plotting as plots


def _frame() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "Location": "Site",
            "AEP": 1,
            "Duration": 60,
            "TP": 1,
            "Time": [0.0, 1.0, 0.0, 1.0],
            "Flow": [6.0, 0.0, 0.0, 9.0],
            "RunID": pd.Categorical(["a", "a", "b", "b"], categories=["a", "b", "unused"]),
        }
    )


def test_each_run_contributes_its_own_peak_and_closure(tmp_path: Path) -> None:
    with (
        patch.object(plots, "read_rorb_parquet", return_value=_frame()),
        patch.object(plots, "plot_peak_flow_distribution") as peaks,
        patch.object(plots, "plot_exceedance_duration") as closures,
    ):
        plots.orchestrate_ensemble_plotting(tmp_path / "runs.parquet", tmp_path, capacity_threshold=5.0)
    assert peaks.call_args.kwargs["df"].set_index("RunID")["PeakFlow"].to_dict() == {"a": 6.0, "b": 9.0}
    assert closures.call_args.kwargs["df"].set_index("RunID")["ClosureTime"].to_dict() == {"a": 0.0, "b": 0.0}


@pytest.mark.parametrize("bad_id", [None, " ", "a"])
def test_ambiguous_or_missing_run_identity_fails_before_plotting(tmp_path: Path, bad_id: str | None) -> None:
    frame = _frame()
    frame["RunID"] = ["a", "a", bad_id, bad_id]
    with (
        patch.object(plots, "read_rorb_parquet", return_value=frame),
        patch.object(plots, "plot_peak_flow_distribution") as peaks,
        pytest.raises(ValueError, match="RunID"),
    ):
        plots.orchestrate_ensemble_plotting(tmp_path / "runs.parquet", tmp_path)
    peaks.assert_not_called()


def test_legacy_single_run_without_id_remains_usable(tmp_path: Path) -> None:
    frame = _frame().iloc[:2].drop(columns="RunID")
    with (
        patch.object(plots, "read_rorb_parquet", return_value=frame),
        patch.object(plots, "plot_peak_flow_distribution") as peaks,
    ):
        plots.orchestrate_ensemble_plotting(tmp_path / "runs.parquet", tmp_path)
    assert peaks.call_args.kwargs["df"]["PeakFlow"].tolist() == [6.0]
