"""Tests for the active TUFLOW POMM peak-report orchestrator."""

from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd

from ryan_library.functions import ensemble_settings as params
from ryan_library.orchestrators.tuflow import pomm_max_items


class TestPommMaxItems:
    @patch("ryan_library.orchestrators.tuflow.pomm_max_items.aggregated_from_paths")
    @patch("ryan_library.orchestrators.tuflow.pomm_max_items.setup_logger")
    def test_run_peak_report_workflow_success(self, mock_setup_logger: MagicMock, mock_agg: MagicMock) -> None:
        """Test successful workflow execution."""
        mock_df = pd.DataFrame({"A": [1]})
        mock_agg.return_value = mock_df

        mock_exporter = MagicMock()

        pomm_max_items.run_peak_report_workflow(script_directory=Path(), exporter=mock_exporter)

        mock_setup_logger.assert_called_once()
        mock_agg.assert_called_once()
        mock_exporter.assert_called_once()

        # Check exporter args
        _, kwargs = mock_exporter.call_args
        assert kwargs["aggregated_df"].equals(mock_df)
        assert kwargs["include_pomm"] is True

    @patch("ryan_library.orchestrators.tuflow.pomm_max_items.aggregated_from_paths")
    @patch("ryan_library.orchestrators.tuflow.pomm_max_items.logger")
    def test_run_peak_report_workflow_no_data(self, mock_logger: MagicMock, mock_agg: MagicMock) -> None:
        """Test workflow with no data found."""
        mock_agg.return_value = pd.DataFrame()

        mock_exporter = MagicMock()

        pomm_max_items.run_peak_report_workflow(script_directory=Path(), exporter=mock_exporter)

        mock_exporter.assert_not_called()
        mock_logger.warning.assert_called()

    @patch("ryan_library.orchestrators.tuflow.pomm_max_items.aggregated_from_paths")
    @patch("ryan_library.orchestrators.tuflow.pomm_max_items.logger")
    def test_run_peak_report_workflow_filtered_empty(self, mock_logger: MagicMock, mock_agg: MagicMock) -> None:
        """Test workflow where location filter results in empty data."""
        mock_agg.return_value = pd.DataFrame()

        mock_exporter = MagicMock()

        pomm_max_items.run_peak_report_workflow(
            script_directory=Path(), locations_to_include=["Loc1"], exporter=mock_exporter
        )

        mock_exporter.assert_not_called()
        # Should verify that it logs about location filter specifically
        args, _ = mock_logger.warning.call_args
        assert "Location filter" in args[0]

    @patch("ryan_library.orchestrators.tuflow.pomm_max_items.run_peak_report_workflow")
    def test_export_median_peak_report(self, mock_workflow: MagicMock) -> None:
        """Test export_median_peak_report wrapper."""
        pomm_max_items.export_median_peak_report(script_directory=Path(), log_level="DEBUG")

        mock_workflow.assert_called_once()
        _, kwargs = mock_workflow.call_args
        exporter = kwargs["exporter"]
        assert exporter.func == pomm_max_items.save_peak_report_median
        assert exporter.keywords["median_rank"] is params.MIDDLE.UPPER_MIDDLE
        assert kwargs["log_level"] == "DEBUG"
        pomm_max_items.export_median_peak_report(median_rank="lower_middle")
        assert mock_workflow.call_args.kwargs["exporter"].keywords["median_rank"] is params.MIDDLE.LOWER_MIDDLE

    @patch("ryan_library.orchestrators.tuflow.pomm_max_items.run_peak_report_workflow")
    def test_export_mean_peak_report(self, mock_workflow: MagicMock) -> None:
        """Test export_mean_peak_report wrapper."""
        pomm_max_items.export_mean_peak_report(script_directory=Path(), log_level="DEBUG")

        mock_workflow.assert_called_once()
        _, kwargs = mock_workflow.call_args
        exporter = kwargs["exporter"]
        assert exporter.func == pomm_max_items.save_peak_report_mean
        assert exporter.keywords["mean_representative"] is params.MEAN.NEAREST_LOWER
        assert exporter.keywords["critical_ranking"] is params.RANK.REPRESENTATIVE
        assert exporter.keywords["expected_tp_count"] == 10
        assert exporter.keywords["standard_durations"] == pomm_max_items.STANDARD_DURATIONS_MINUTES

    @patch("ryan_library.orchestrators.tuflow.pomm_max_items.run_peak_report_workflow")
    def test_mean_coverage_settings_forwarded(self, mock_workflow: MagicMock) -> None:
        pomm_max_items.export_mean_peak_report(standard_durations=[30, 60, 120], expected_tp_count=5)
        _, kwargs = mock_workflow.call_args
        exporter = kwargs["exporter"]
        assert exporter.keywords["expected_tp_count"] == 5
        assert exporter.keywords["standard_durations"] == [30, 60, 120]
