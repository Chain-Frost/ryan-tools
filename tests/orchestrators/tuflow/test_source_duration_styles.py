"""Style only the planned outputs and refuse existing styles before processing."""

import csv
from collections.abc import Sequence
from pathlib import Path
from unittest.mock import patch

import pytest

from ryan_library.functions.tuflow.asc_to_asc_raster_operations import source_output_paths
from ryan_library.functions.tuflow.asc_to_asc_runner import RasterOperationJob
from ryan_library.orchestrators.tuflow.asc2asc_stat_then_max_by_search import run_stat_then_max_workflow
from ryan_library.orchestrators.tuflow.asc_to_asc_batch import StageExecutionSummary


def _run(root: Path, *, dry_run: bool = False, write_source: bool = True) -> int:
    return run_stat_then_max_workflow(
        first_stage_statistic="median",
        search_root=root,
        output_root=root / "outputs",
        input_glob="*.tif",
        expected_tps=frozenset({1, 2}),
        scenarios=["DEV"],
        result_types=["d_HR_Max"],
        write_source=write_source,
        style_source=True,
        dry_run=dry_run,
        use_live_dashboard=False,
    )


def _inputs(root: Path, *, tp_first: bool = False) -> None:
    grids = root / "model" / "grids"
    grids.mkdir(parents=True)
    for duration in ("0030m", "0060m"):
        for tp in (1, 2):
            tp_token = f"TP{tp:02d}"
            timing = f"{tp_token}_{duration}" if tp_first else f"{duration}_{tp_token}"
            (grids / f"site_DEV_01.0p_{timing}_d_HR_Max.tif").write_bytes(b"mock raster input")


def _stage(*, jobs: Sequence[RasterOperationJob], **_kwargs: object) -> StageExecutionSummary:
    for job in jobs:
        source, legend = (Path(p) for p in source_output_paths(str(job.output_file)))
        source.parent.mkdir(parents=True, exist_ok=True)
        source.touch()
        inputs = [p for group in (job.original_input_groups or ()) for p in group] or list(job.input_files)
        with legend.open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(["source_id", "source_file"])
            writer.writerows(enumerate(inputs, start=1))
    return StageExecutionSummary(len(jobs), len(jobs), 0)


@pytest.mark.parametrize("tp_first", [False, True])
def test_only_current_job_outputs_are_styled_and_existing_styles_block_rerun(tmp_path: Path, tp_first: bool) -> None:
    _inputs(tmp_path, tp_first=tp_first)
    unrelated = tmp_path / "outputs" / "unrelated_src.tif"
    unrelated.parent.mkdir()
    unrelated.touch()
    with patch(
        "ryan_library.orchestrators.tuflow.asc2asc_stat_then_max_by_search.run_raster_operation_stage",
        side_effect=_stage,
    ) as stage:
        assert _run(tmp_path) == 0
        assert stage.call_count == 2
    styles = list((tmp_path / "outputs").rglob("*.qml"))
    assert len(styles) == 3
    assert not unrelated.with_suffix(".qml").exists()
    snapshot = {p: p.read_bytes() for p in styles}
    with patch("ryan_library.orchestrators.tuflow.asc2asc_stat_then_max_by_search.run_raster_operation_stage") as stage:
        assert _run(tmp_path) == 1
        stage.assert_not_called()
    assert all(p.read_bytes() == content for p, content in snapshot.items())


def test_dry_run_and_disabled_sources_write_nothing(tmp_path: Path) -> None:
    _inputs(tmp_path)
    assert _run(tmp_path, dry_run=True) == 0
    assert not (tmp_path / "outputs").exists()
    assert _run(tmp_path, write_source=False) == 1
    assert not (tmp_path / "outputs").exists()


def test_stage_failure_prevents_styling(tmp_path: Path) -> None:
    _inputs(tmp_path)
    with patch(
        "ryan_library.orchestrators.tuflow.asc2asc_stat_then_max_by_search.run_raster_operation_stage",
        return_value=StageExecutionSummary(2, 0, 2),
    ) as stage:
        assert _run(tmp_path) == 1
        stage.assert_called_once()
    assert not (tmp_path / "outputs").exists()


@pytest.mark.parametrize("has_unaffected_maximum", [False, True])
def test_incomplete_group_still_styles_successful_outputs(tmp_path: Path, has_unaffected_maximum: bool) -> None:
    if has_unaffected_maximum:
        _inputs(tmp_path)
    grids = tmp_path / "model" / "grids"
    grids.mkdir(parents=True, exist_ok=True)
    for timing in ("0030m_TP01", "0030m_TP02", "0060m_TP01"):
        (grids / f"site_DEV_02.0p_{timing}_d_HR_Max.tif").write_bytes(b"mock raster input")
    output = tmp_path / "outputs"
    withheld = output / "max_of_medians" / "DEV" / "02.0p" / "site_DEV_02.0p_TPMedian-DurMax_d_HR_Max_src.qml"
    withheld.parent.mkdir(parents=True)
    withheld.write_bytes(b"existing withheld style")

    with patch(
        "ryan_library.orchestrators.tuflow.asc2asc_stat_then_max_by_search.run_raster_operation_stage",
        side_effect=_stage,
    ) as stage:
        assert _run(tmp_path) == 1
        assert stage.call_count == (2 if has_unaffected_maximum else 1)

    created_styles = set(output.rglob("*.qml")) - {withheld}
    assert withheld.read_bytes() == b"existing withheld style"
    assert len(created_styles) == (4 if has_unaffected_maximum else 1)
    assert "site_DEV_02.0p_0030m_TPMedian_d_HR_Max_src.qml" in {path.name for path in created_styles}
