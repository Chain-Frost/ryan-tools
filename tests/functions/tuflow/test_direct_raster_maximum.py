"""Real-raster acceptance of direct maximum discovery and explicit zero policy."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Literal, cast

import numpy as np
import numpy.typing as npt
import pytest
import rasterio
from affine import Affine

from ryan_library.orchestrators.tuflow.asc2asc_max_by_search import (
    MaxSearch,
    build_max_searches,
    discover_max_jobs,
    run_max_workflow,
)

RESULT_TYPES = ("d_Max", "h_Max", "d_HR_Max", "h_HR_Max", "V_Max")
TRANSFORM = Affine(2, 0, 100, 0, -2, 200)


def _write(path: Path, values: npt.NDArray[np.float32], nodata: float, mask: npt.NDArray[np.uint8]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=values.shape[1],
        height=values.shape[0],
        count=1,
        dtype="float32",
        transform=TRANSFORM,
        crs="EPSG:28350",
        nodata=nodata,
    ) as dataset:
        dataset.write(values, 1)
        dataset.write_mask(mask)


def _searches() -> tuple[MaxSearch, ...]:
    return build_max_searches(
        input_glob_template="**/*{result_type}.tif",
        output_filename_template="all_runs_maximum_{result_type}.tif",
        template_axes={"result_type": RESULT_TYPES},
        original_runs_only=True,
    )


def test_direct_maximum_all_types_and_read_only_manifest(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    root = tmp_path / "grids"
    output = root / "generated"
    first = np.array([[0, 2, 0, -3], [-3, 2, np.nan, -3]], dtype=np.float32)
    second = np.array([[-9999, -9999, 0, -9999], [-2, 5, 7, np.inf]], dtype=np.float32)
    first_mask = np.full(first.shape, 255, dtype=np.uint8)
    second_mask = np.full(first.shape, 255, dtype=np.uint8)
    second_mask[0, 1] = 0
    second_mask[1, 2] = 0
    third = np.full(first.shape, -9999, dtype=np.float32)
    third_mask = np.full(first.shape, 255, dtype=np.uint8)
    # A genuine third-run contributor demonstrates aggregation over all durations/TPs.
    # It is valid only in the two positive-result cells.
    third[0, 1] = 1
    third[1, 1] = 6
    original: list[Path] = []
    for result_type in RESULT_TYPES:
        for name, values, nodata, mask in (
            (f"Model_EXG_01.0p_00060m_TP01_{result_type}.tif", first, 0.0, first_mask),
            (f"Model+EXG+01.0p+00120m+TP02_{result_type}.tif", second, -9999.0, second_mask),
            (f"Model_EXG_01.0p_00060m_TP03_{result_type}.tif", third, -9999.0, third_mask),
        ):
            path = root / name
            _write(path, values, nodata, mask)
            original.append(path)
        _write(root / f"Model_EXG_01.0p_00060m_TPMean_{result_type}.tif", first + 500, 0, first_mask)
        _write(root / f"all_runs_maximum_{result_type}.tif", first + 500, 0, first_mask)
        _write(output / f"Old_EXG_01.0p_00060m_TP01_{result_type}.tif", first + 500, 0, first_mask)
    _write(root / "Model_EXG_01.0p_00060m_TP01_DEM.tif", first, 0, first_mask)
    before = {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in root.rglob("*") if path.is_file()}

    searches = _searches()
    jobs = discover_max_jobs(search_root=root, output_root=output, searches=searches, nodata_policy="zero")
    assert len(jobs) == 5
    assert all(len(job.input_files) == 3 and job.nodata_policy == "zero" for job in jobs)
    assert {path for job in jobs for path in job.input_files} == set(original)
    assert (
        run_max_workflow(
            search_root=root,
            searches=searches,
            output_root=output,
            nodata_policy="zero",
            dry_run=True,
            workers=2,
            cache_mb=8,
            chunk_mb=1,
            memory_budget_mb=512,
            gdal_threads=1,
            use_live_dashboard=False,
        )
        == 0
    )
    console = capsys.readouterr().out
    assert all(str(path) in console.replace("\\\\", "\\") for path in original)
    assert {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in root.rglob("*") if path.is_file()} == before

    assert (
        run_max_workflow(
            search_root=root,
            searches=searches,
            output_root=output,
            nodata_policy="zero",
            workers=2,
            cache_mb=8,
            chunk_mb=1,
            memory_budget_mb=512,
            gdal_threads=1,
            use_live_dashboard=False,
        )
        == 0
    )
    expected = np.array([[np.nan, 2, 0, 0], [0, 6, np.nan, 0]], dtype=np.float32)
    # All-valid negative case is tested separately because the third run is invalid at those cells.
    for job in jobs:
        with rasterio.open(job.output_file) as result:
            assert result.transform == TRANSFORM
            np.testing.assert_array_equal(result.read(1), expected)
            np.testing.assert_array_equal(result.read_masks(1) != 0, np.isfinite(expected))
    (manifest_path,) = output.glob("raster_maximum_manifest_*.json")
    manifest = cast("dict[str, Any]", json.loads(manifest_path.read_text(encoding="utf-8")))
    assert manifest["nodata_policy"] == "zero"
    assert manifest["output_nodata"] == "NaN"
    assert {Path(path) for job in manifest["jobs"] for path in job["inputs"]} == set(original)
    assert all(hashlib.sha256(path.read_bytes()).hexdigest() == before[path] for path in before)


@pytest.mark.parametrize(
    ("policy", "expected"),
    [
        ("zero", [-2, 0, 0, 2, np.nan, 0]),
        ("exclude", [-2, 0, -3, 2, np.nan, 0]),
        ("require_all", [-2, np.nan, np.nan, np.nan, np.nan, 0]),
    ],
)
def test_direct_maximum_negative_and_zero_with_colliding_nodata(
    tmp_path: Path, policy: Literal["zero", "exclude", "require_all"], expected: list[float]
) -> None:
    root, output = tmp_path / "input", tmp_path / "output"
    first = np.array([[-3, 0, -3, 2, 0, -2]], dtype=np.float32)
    second = np.array([[-2, 0, -9999, -9999, -9999, 0]], dtype=np.float32)
    mask = np.full(first.shape, 255, dtype=np.uint8)
    _write(root / "Model_EXG_01.0p_00060m_TP01_h_Max.tif", first, 0, mask)
    _write(root / "Model_EXG_01.0p_00120m_TP02_h_Max.tif", second, -9999, mask)
    search = MaxSearch("elevation", "*h_Max.tif", "output.tif", "h_Max")
    assert (
        run_max_workflow(
            search_root=root,
            searches=[search],
            output_root=output,
            nodata_policy=policy,
            workers=1,
            cache_mb=8,
            chunk_mb=1,
            memory_budget_mb=512,
            gdal_threads=1,
            use_live_dashboard=False,
        )
        == 0
    )
    with rasterio.open(output / "output.tif") as result:
        assert result.nodata is not None
        assert np.isnan(result.nodata)
        np.testing.assert_array_equal(result.read(1), [expected])
        np.testing.assert_array_equal(result.read_masks(1) != 0, np.isfinite([expected]))
    (manifest_path,) = output.glob("raster_maximum_manifest_*.json")
    manifest = cast("dict[str, Any]", json.loads(manifest_path.read_text(encoding="utf-8")))
    assert manifest["nodata_policy"] == policy
    assert manifest["output_nodata"] == "NaN"


@pytest.mark.parametrize("collision", [False, True])
def test_mixed_searches_report_planned_encoding_and_preserve_validity(tmp_path: Path, collision: bool) -> None:
    root, output = tmp_path / "input", tmp_path / "output"
    values = np.array([[-2, 0]], dtype=np.float32)
    mask = np.full(values.shape, 255, dtype=np.uint8)
    _write(root / "Model_EXG_01.0p_00060m_TP01_h_Max.tif", values, 0, mask)
    if collision:
        _write(root / "Model_EXG_01.0p_00060m_TP02_h_Max.tif", np.array([[0, -9999]], dtype=np.float32), -9999, mask)
    searches = [
        MaxSearch("legacy", "*h_Max.tif", "legacy.tif"),
        MaxSearch("original runs", "*h_Max.tif", "direct.tif", "h_Max"),
    ]
    assert (
        run_max_workflow(
            search_root=root,
            searches=searches,
            output_root=output,
            workers=1,
            cache_mb=8,
            chunk_mb=1,
            memory_budget_mb=512,
            gdal_threads=1,
            use_live_dashboard=False,
        )
        == 0
    )
    with rasterio.open(output / "legacy.tif") as result:
        if collision:
            assert result.nodata is not None
            assert np.isnan(result.nodata)
            assert result.read(1)[0, 0] == 0
        else:
            assert result.nodata == 0
        np.testing.assert_array_equal(result.read_masks(1), [[255, 0]])
    with rasterio.open(output / "direct.tif") as result:
        assert result.nodata is not None
        assert np.isnan(result.nodata)
        np.testing.assert_array_equal(result.read_masks(1), [[255, 0]])

    (manifest_path,) = output.glob("raster_maximum_manifest_*.json")
    manifest = cast("dict[str, Any]", json.loads(manifest_path.read_text(encoding="utf-8")))
    assert manifest["nodata_policy"] == "require_all"
    assert manifest["output_nodata"] == "per job"
    assert [job["output_nodata"] for job in manifest["jobs"]] == ["native default", "NaN"]


def test_direct_discovery_refuses_conflicts_and_missing_root(tmp_path: Path) -> None:
    root = tmp_path / "grids"
    root.mkdir()
    search = MaxSearch("direct", "*.tif", "maximum.tif", "V_Max")
    with pytest.raises(ValueError, match="separate output root"):
        discover_max_jobs(search_root=root, searches=[search])
    with pytest.raises(ValueError, match="same output"):
        discover_max_jobs(search_root=root, output_root=tmp_path / "output", searches=[search, search])
    with pytest.raises(ValueError, match="within the search root"):
        discover_max_jobs(
            search_root=root,
            searches=[MaxSearch("outside", "../*.tif", "maximum.tif")],
        )
    assert (
        run_max_workflow(
            search_root=root,
            searches=[search],
            output_root=tmp_path / "absent",
            dry_run=True,
        )
        == 1
    )
    assert not (tmp_path / "absent").exists()
