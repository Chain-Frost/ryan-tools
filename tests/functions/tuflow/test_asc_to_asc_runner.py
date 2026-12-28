"""Unit tests for ASC_to_ASC execution and supporting workflow helpers."""

from ryan_library.orchestrators.tuflow.asc_to_asc_batch import (
    DashboardOptions,
    run_raster_operation_stage,
)


def test_run_raster_operation_stage_empty_without_executable() -> None:
    summary = run_raster_operation_stage(
        jobs=[],
        stage_name="s",
        dashboard_title="t",
        dashboard_subtitle="s",
        workers=2,
        dashboard_options=DashboardOptions(),
    )
    assert summary.total == 0
    assert summary.ok
