"""Regression coverage for tiled XYZ terrain exports to 12d."""

import csv
import os
import subprocess
import sys
from collections.abc import Callable
from importlib import import_module
from pathlib import Path
from runpy import run_path
from shutil import copyfile
from types import ModuleType
from typing import Any, TextIO, cast
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest
import rasterio
from affine import Affine
from numpy.typing import NDArray
from rasterio.transform import from_origin

from ryan_library.functions.terrain_processing import read_geotiff

SCRIPTS = Path(__file__).absolute().parents[1] / "ryan-scripts" / "12D-python"
THIN_SCRIPT = SCRIPTS / "thin-raster-terrain-for-12D_v5.py"
FULL_SCRIPT = SCRIPTS / "tif-to-csv-valid-only_v6a.py"


@pytest.fixture
def thinning(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    # Import by filename from a discoverable path so spawned workers can import it too.
    monkeypatch.setattr(sys, "path", [str(SCRIPTS), *sys.path])
    monkeypatch.setattr("os.cpu_count", lambda: 2)
    return import_module(THIN_SCRIPT.stem)


def _write_raster(
    path: Path,
    values: NDArray[np.number[Any]],
    transform: Affine,
    *,
    nodata: int | None = None,
    mask: NDArray[np.uint8] | None = None,
) -> None:
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=values.shape[1],
        height=values.shape[0],
        count=1,
        dtype=values.dtype.name,
        crs="EPSG:7850",
        transform=transform,
        nodata=nodata,
    ) as output:
        output.write(values, 1)
        if mask is not None:
            output.write_mask(mask)


def _read_points(path: Path) -> list[tuple[float, float, float]]:
    with path.open(encoding="utf-8", newline="") as source:
        reader = csv.DictReader(source)
        assert reader.fieldnames == ["X", "Y", "Z"]
        return [(float(row["X"]), float(row["Y"]), float(row["Z"])) for row in reader]


@pytest.mark.parametrize("dtype", ["float32", "int16"])
@pytest.mark.parametrize("tile_size", [5, 6])
def test_tiling_and_factors_match_full_density_reference(
    tmp_path: Path, thinning: ModuleType, dtype: str, tile_size: float
) -> None:
    dem = tmp_path / "trial.tif"
    values = np.array([[10, -2, 10, 14, 10]] * 5, dtype=dtype)
    values[2, 2], values[4, 0] = -9999, 0
    _write_raster(dem, values, from_origin(400000, 6500000, 2, 2), nodata=-9999)
    full_writer = cast("Callable[[pd.DataFrame, Path, str], None]", run_path(str(FULL_SCRIPT))["save_full_csv"])
    full_writer(read_geotiff(dem), tmp_path, "reference")
    reference = _read_points(tmp_path / "reference.csv")
    expected = {
        (400001.0 + 2 * col, 6499999.0 - 2 * row, float(values[row, col]))
        for row in range(5)
        for col in range(5)
        if (row, col) != (2, 2)
    }
    assert len(reference) == 24
    assert set(reference) == expected

    thinning.process_terrain_data(dem, tmp_path, [1, 2], tile_size=tile_size)
    for factor, count in [(1, 24), (2, 8)]:
        paths = sorted(tmp_path.glob(f"trial_Tile_*_GRID_DTM_thinned_factor_{factor}.csv"))
        assert paths
        points = [point for path in paths for point in _read_points(path)]
        spacing = 2 * factor
        assert len(points) == count
        assert set(points) == {
            (x, y, z) for x, y, z in expected if (x - 400001) % spacing == (y - 6499999) % spacing == 0
        }


def test_affine_centres_respect_explicit_masks_and_nonfinite_values(tmp_path: Path, thinning: ModuleType) -> None:
    dem = tmp_path / "sheared.tif"
    values = np.array([[0, -2, np.nan], [3, np.inf, 5]], dtype=np.float32)
    mask = np.full(values.shape, 255, dtype=np.uint8)
    mask[1, 0] = 0
    # Rasterio's explicit valid-data mask takes precedence over the NoData tag.
    _write_raster(dem, values, Affine(2, 1, 100, 1, -3, 200), nodata=0, mask=mask)

    thinning.process_terrain_data(dem, tmp_path, [1], tile_size=1)

    paths = sorted(tmp_path.glob("sheared_Tile_*.csv"))
    assert len(paths) == 3
    assert {point for path in paths for point in _read_points(path)} == {
        (101.5, 199.0, 0.0),
        (103.5, 200.0, -2.0),
        (106.5, 198.0, 5.0),
    }


def test_worker_propagates_output_collision_and_preserves_existing_csv(tmp_path: Path, thinning: ModuleType) -> None:
    dem = tmp_path / "collision.tif"
    _write_raster(dem, np.ones((2, 2), dtype=np.int16), from_origin(100, 200, 2, 2))
    existing = tmp_path / "collision_Tile_0_0_GRID_DTM_thinned_factor_1.csv"
    existing.write_text("previous export\n", encoding="utf-8")

    with pytest.raises(FileExistsError, match=existing.name):
        thinning.process_terrain_data(dem, tmp_path, [1], tile_size=2)

    assert existing.read_text(encoding="utf-8") == "previous export\n"


def test_write_failure_cleans_incomplete_csv(tmp_path: Path, thinning: ModuleType) -> None:
    output = tmp_path / "partial.csv"
    frame = MagicMock(spec=pd.DataFrame)

    def fail_after_write(file: TextIO, *, index: bool) -> None:
        assert not index
        file.write("X,Y,Z\n")
        message = "simulated write failure"
        raise OSError(message)

    frame.to_csv.side_effect = fail_after_write
    with pytest.raises(OSError, match="simulated write failure"):
        thinning.save_thinned_data(frame, output, "Tile_0_0", 1)

    assert not output.exists()


def test_cli_exit_status_reports_failure_without_completion(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # The copied script must use the same checkout even without an editable installation.
    existing = os.environ.get("PYTHONPATH")
    paths = [str(SCRIPTS.parents[1]), *([existing] if existing else [])]
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join(paths))
    local_script = tmp_path / THIN_SCRIPT.name
    copyfile(THIN_SCRIPT, local_script)
    dem = tmp_path / "main-section-clip.tif"
    _write_raster(dem, np.ones((2, 2), dtype=np.int16), from_origin(100, 200, 2, 2))
    command = [sys.executable, str(local_script)]
    success = subprocess.run(command, capture_output=True, text=True, check=False, timeout=30)
    assert success.returncode == 0, success.stdout + success.stderr
    assert "All processing complete" in success.stdout + success.stderr
    assert (tmp_path / "thinned-data4" / "main-section-clip_Tile_0_0_GRID_DTM_thinned_factor_2.csv").is_file()

    failure = subprocess.run(command, capture_output=True, text=True, check=False, timeout=30)
    assert failure.returncode == 1, failure.stdout + failure.stderr
    assert "Terrain export failed" in failure.stdout + failure.stderr
    assert "All processing complete" not in failure.stdout + failure.stderr
