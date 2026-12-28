"""Tests for the generic temporal-pattern statistic then maximum workflow."""

from __future__ import annotations

# pyright: reportMissingTypeStubs=false, reportUnknownVariableType=false, reportUnknownMemberType=false, reportUnknownArgumentType=false
import csv
from pathlib import Path

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

from ryan_library.functions import ensemble_settings as params
from ryan_library.functions.tuflow.asc_to_asc_raster_operations import MeanValueMethod, source_output_paths
from ryan_library.functions.tuflow.asc_to_asc_runner import run_python_raster_job
from ryan_library.orchestrators.tuflow.asc2asc_stat_then_max_by_search import (
    FirstStageStatistic,
    ParsedRaster,
    discover_max_jobs,
    discover_rasters,
    discover_stat_jobs,
    run_stat_then_max_workflow,
)


def _write_cell(path: Path, value: float) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=1,
        height=1,
        count=1,
        dtype="float64",
        nodata=-9999.0,
        transform=from_origin(0.0, 1.0, 1.0, 1.0),
    ) as dataset:
        dataset.write(np.array([[value]], dtype=np.float64), 1)


@pytest.mark.parametrize(
    ("statistic", "operation", "token", "maximum_folder", "expected_tp"),
    [
        ("median", "-statMedian", "TPMedian", "max_of_medians", 6),
        ("median_lower", "median_lower", "TPMedianLower", "max_of_lower_medians", 5),
    ],
)
def test_median_then_max_flattens_source_to_original_tp(
    tmp_path: Path,
    statistic: FirstStageStatistic,
    operation: str,
    token: str,
    maximum_folder: str,
    expected_tp: int,
) -> None:
    grid_directory = tmp_path / "results" / "grids"
    for duration_index, duration in enumerate(("00060m", "00120m")):
        for tp in range(1, 11):
            source = grid_directory / f"Model_EXG_01.0p_{duration}_TP{tp:02d}_V_Max.tif"
            _write_cell(source, duration_index * 10.0 + tp)

    rasters = discover_rasters(
        search_root=grid_directory.parent,
        input_glob="*.tif",
        scenarios=("EXG",),
        result_types=("V_Max",),
        first_stage_statistic=statistic,
    )
    stat_jobs, incomplete = discover_stat_jobs(
        rasters=rasters,
        output_root=tmp_path / "outputs",
        expected_tps=frozenset(range(1, 11)),
        first_stage_statistic=statistic,
        write_source=True,
    )
    max_jobs = discover_max_jobs(stat_jobs=stat_jobs, output_root=tmp_path / "outputs", write_source=True)

    assert incomplete == []
    assert [details.duration for details in stat_jobs] == ["00060m", "00120m"]
    assert all(details.job.operation == operation for details in stat_jobs)
    assert all(details.job.output_file.name.endswith(f"_{token}_V_Max.tif") for details in stat_jobs)
    assert len(max_jobs) == 1
    maximum_job, durations = max_jobs[0]
    assert durations == ["00060m", "00120m"]
    assert maximum_job.original_input_groups == tuple(details.job.input_files for details in stat_jobs)
    assert maximum_folder in maximum_job.output_file.parts
    assert maximum_job.output_file.name.endswith(f"_{token}-DurMax_V_Max.tif")

    for details in stat_jobs:
        run_python_raster_job(job=details.job)
    run_python_raster_job(job=maximum_job)

    with rasterio.open(maximum_job.output_file) as dataset:
        assert dataset.read(1)[0, 0] == 10.0 + expected_tp
    source_path, legend_path = source_output_paths(str(maximum_job.output_file))
    with rasterio.open(source_path) as dataset:
        source_id = int(dataset.read(1)[0, 0])
    with legend_path.open(newline="", encoding="utf-8") as stream:
        legend = {int(row["source_id"]): Path(row["source_file"]) for row in csv.DictReader(stream)}

    winning_source = legend[source_id]
    assert winning_source.name == f"Model_EXG_01.0p_00120m_TP{expected_tp:02d}_V_Max.tif"
    assert "TPMedian" not in winning_source.name


def test_median_discovery_uses_deterministic_tuflow_naming(raster_test_data: Path) -> None:
    search_root = raster_test_data / "tuflow_statistics" / "mean_then_max"
    parsed = discover_rasters(
        search_root=search_root,
        input_glob="*.tif",
        scenarios=("EXG", "DEV"),
        result_types=("d_HR_Max", "h_HR_Max", "V_Max"),
        first_stage_statistic="median",
    )
    tmp_output = search_root / "test_outputs"
    stat_jobs, incomplete = discover_stat_jobs(
        rasters=parsed,
        output_root=tmp_output,
        expected_tps=frozenset(range(1, 11)),
        first_stage_statistic="median",
    )
    max_jobs = discover_max_jobs(stat_jobs=stat_jobs, output_root=tmp_output)

    assert incomplete == []
    assert len(stat_jobs) == 12
    assert len(max_jobs) == 6
    assert all("TPMedian" in details.job.output_file.name for details in stat_jobs)
    assert all("TPMedian-DurMax" in job.output_file.name for job, _ in max_jobs)
    grouping_keys = {(details.scenario, details.aep, details.result_type) for details in stat_jobs}
    assert all(
        [
            details.duration_minutes
            for details in stat_jobs
            if (details.scenario, details.aep, details.result_type) == key
        ]
        == sorted(
            details.duration_minutes
            for details in stat_jobs
            if (details.scenario, details.aep, details.result_type) == key
        )
        for key in grouping_keys
    )


@pytest.mark.parametrize("mean_value_method", ["asc_to_asc", "closest_source", "arithmetic"])
def test_mean_jobs_expose_value_selection_method(tmp_path: Path, mean_value_method: MeanValueMethod) -> None:
    raster = ParsedRaster(
        path=tmp_path / "Model_EXG_01.0p_00060m_TP01_V_Max.tif",
        grid_directory=tmp_path,
        scenario="EXG",
        aep="01.0p",
        duration="00060m",
        duration_minutes=60.0,
        tp_number=1,
        result_type="V_Max",
        trim_run_code="Model_EXG",
        mean_name="Model_EXG_01.0p_00060m_TPMean_V_Max.tif",
        max_name="Model_EXG_01.0p_TPMean-DurMax_V_Max.tif",
    )

    jobs, incomplete = discover_stat_jobs(
        rasters=[raster],
        output_root=tmp_path / "outputs",
        expected_tps=frozenset({1}),
        first_stage_statistic="mean",
        mean_value_method=mean_value_method,
    )

    assert incomplete == []
    assert jobs[0].job.mean_value_method == mean_value_method


def test_mean_job_default_uses_asc_to_asc_selection(tmp_path: Path) -> None:
    rasters: list[ParsedRaster] = []
    for tp, value in enumerate((1.0, 4.0, 10.0), start=1):
        source = tmp_path / f"Model_EXG_01.0p_00060m_TP{tp:02d}_V_Max.tif"
        _write_cell(source, value)
        rasters.append(
            ParsedRaster(
                source,
                tmp_path,
                "EXG",
                "01.0p",
                "00060m",
                60.0,
                tp,
                "V_Max",
                "Model_EXG",
                "mean.tif",
                "maximum.tif",
            )
        )

    jobs, _ = discover_stat_jobs(
        rasters=rasters,
        output_root=tmp_path,
        expected_tps=frozenset({1, 2, 3}),
        first_stage_statistic="mean",
        write_source=True,
    )

    assert jobs[0].job.mean_value_method == "asc_to_asc"
    run_python_raster_job(job=jobs[0].job)
    with rasterio.open(jobs[0].job.output_file) as dataset:
        assert dataset.read(1)[0, 0] == 5.0
    source_path, legend_path = source_output_paths(str(jobs[0].job.output_file))
    with rasterio.open(source_path) as dataset:
        assert dataset.read(1)[0, 0] == 3
    with legend_path.open(newline="", encoding="utf-8") as stream:
        legend = {int(row["source_id"]): Path(row["source_file"]) for row in csv.DictReader(stream)}
    assert legend[3].name == "Model_EXG_01.0p_00060m_TP03_V_Max.tif"


@pytest.mark.parametrize(
    ("ranking", "representative", "write_source", "expected_value", "expected_duration"),
    [
        ("statistic", "upper_middle", True, 7.0, "00120m"),
        ("representative", "upper_middle", True, 8.0, "00060m"),
        ("representative", "upper_middle", False, 8.0, "00060m"),
        ("statistic", "none", True, 7.0, "00120m"),
    ],
)
def test_explicit_raster_workflow_ranks_and_flattens_selected_duration(
    tmp_path: Path,
    ranking: params.CriticalRanking,
    representative: params.Representative,
    write_source: bool,
    expected_value: float,
    expected_duration: str,
) -> None:
    grid_directory = tmp_path / "grids"
    for duration, values in (("00060m", (0.0, 4.0, 8.0, 10.0)), ("00120m", (6.0, 7.0, 7.0, 9.0))):
        for tp, value in enumerate(values, 1):
            _write_cell(grid_directory / f"Model_EXG_01.0p_{duration}_TP{tp:02d}_V_Max.tif", value)
    output_root = tmp_path / "outputs"

    assert (
        run_stat_then_max_workflow(
            search_root=tmp_path,
            output_root=output_root,
            input_glob="*.tif",
            expected_tps=frozenset(range(1, 5)),
            scenarios=("EXG",),
            result_types=("V_Max",),
            statistic=params.STAT.MEDIAN,
            representative=representative,
            critical_ranking=ranking,
            write_source=write_source,
            strict=True,
            workers=1,
            use_live_dashboard=False,
        )
        == 0
    )

    policy_root = output_root / f"median__{representative}__rank_{ranking}"
    first_stage = list(policy_root.glob("arithmetic_medians/**/*_00060m_TPMedianArithmetic_V_Max.tif"))
    assert len(first_stage) == 1
    with rasterio.open(first_stage[0]) as dataset:
        assert dataset.read(1)[0, 0] == 6.0
        assert dataset.tags(ns="ryan_tools")["raster_value"] == "statistic"
    companion = first_stage[0].with_stem(first_stage[0].stem + "_representative")
    if representative == "none":
        assert not companion.exists()
    else:
        with rasterio.open(companion) as dataset:
            assert dataset.read(1)[0, 0] == 8.0
            assert dataset.tags(ns="ryan_tools")["raster_value"] == "representative"
    maximum = list(policy_root.glob("max_of_arithmetic_medians/**/*-DurMax_V_Max.tif"))
    assert len(maximum) == 1
    with rasterio.open(maximum[0]) as dataset:
        assert dataset.read(1)[0, 0] == expected_value
        assert dataset.tags(ns="ryan_tools")["raster_value"] == f"critical_{ranking}"
    source, legend = source_output_paths(str(maximum[0]))
    if write_source and representative != "none":
        with rasterio.open(source) as dataset:
            source_id = int(dataset.read(1)[0, 0])
        with legend.open(newline="", encoding="utf-8") as stream:
            rows = {int(row["source_id"]): row for row in csv.DictReader(stream)}
        assert rows[source_id]["source_file"] == str(
            grid_directory / f"Model_EXG_01.0p_{expected_duration}_TP03_V_Max.tif"
        )
        assert rows[source_id]["cell_count"] == "1"
    else:
        assert not source.exists()
        assert not legend.exists()


def test_raster_workflow_rejects_representative_ranking_without_a_representative(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert (
        run_stat_then_max_workflow(
            search_root=tmp_path,
            output_root=tmp_path / "outputs",
            input_glob="*.tif",
            expected_tps=frozenset({1}),
            scenarios=("EXG",),
            result_types=("V_Max",),
            representative="none",
            critical_ranking="representative",
            dry_run=True,
        )
        == 1
    )
    assert "Cannot rank by representative with representative=none" in capsys.readouterr().out
