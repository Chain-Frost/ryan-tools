"""Raster discovery must leave logging available for subsequent report workflows."""

from pathlib import Path
from unittest.mock import patch

from loguru import logger

from ryan_library.orchestrators.tuflow.asc2asc_stat_then_max_by_search import run_stat_then_max_workflow


def test_empty_raster_search_preserves_caller_logging(tmp_path: Path) -> None:
    """A failed discovery must not silence other processors or override a caller's disabled namespace."""
    with patch.object(logger, "disable") as disable, patch.object(logger, "enable") as enable:
        result = run_stat_then_max_workflow(
            first_stage_statistic="median",
            search_root=tmp_path,
            output_root=tmp_path / "outputs",
            input_glob="*.tif",
            expected_tps=frozenset({1}),
            scenarios=["DEV"],
            result_types=["d_HR_Max"],
            dry_run=True,
        )
    assert result == 1
    disable.assert_not_called()
    enable.assert_not_called()
