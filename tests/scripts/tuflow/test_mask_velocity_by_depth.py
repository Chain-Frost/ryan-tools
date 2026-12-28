"""Exercise mask_velocity_by_depth.py with aligned synthetic depth and velocity grids."""

# pyright: reportMissingTypeStubs=false, reportUnknownVariableType=false, reportUnknownMemberType=false, reportUnknownArgumentType=false

from __future__ import annotations

import importlib.util
import shutil
from pathlib import Path
from types import ModuleType

import numpy as np
import rasterio
from rasterio.transform import from_origin

from ryan_library.functions.gdal.raster_processing import read_masked_raster_band


def _load_mask_velocity_by_depth() -> ModuleType:
    script = (
        Path(__file__).parents[3] / "ryan-scripts" / "TUFLOW-python" / "raster_processing" / "mask_velocity_by_depth.py"
    )
    spec = importlib.util.spec_from_file_location("mask_velocity_by_depth_for_tests", script)
    if spec is None or spec.loader is None:
        msg = f"Unable to load {script}"
        raise ImportError(msg)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_mask_velocity_by_depth_uses_fine_depth_grid_without_mutating_fixture(
    raster_test_data: Path, tmp_path: Path
) -> None:
    source_directory = raster_test_data / "velocity_masker"
    velocity_name = "Synthetic_EXG_01p_060m_TP01_V_Max.tif"
    depth_name = "Synthetic_EXG_01p_060m_TP01_d_HR_Max.tif"
    velocity_path = Path(shutil.copy2(source_directory / velocity_name, tmp_path / velocity_name))
    depth_path = Path(shutil.copy2(source_directory / depth_name, tmp_path / depth_name))
    module = _load_mask_velocity_by_depth()
    assert module.derive_depth_path(velocity_path) == depth_path

    succeeded = module.process_velocity_file(
        velocity_path=velocity_path,
        depth_path=depth_path,
        threshold=0.05,
        aep_label="01.00p",
    )

    assert succeeded is True
    assert velocity_path.read_bytes() == (source_directory / velocity_name).read_bytes()
    display = tmp_path / f"{velocity_path.stem}_display.tif"
    reason = read_masked_raster_band(display, band=2)
    assert np.count_nonzero(reason.filled(0) == 1) == 25
    assert np.count_nonzero(reason.filled(0) == 2) == 37
    assert np.count_nonzero(reason.mask) == 2


def _grid(path: Path, values: list[float], invalid: int | None = None) -> None:
    with (
        rasterio.Env(GDAL_TIFF_INTERNAL_MASK=False),
        rasterio.open(
            path,
            "w",
            driver="GTiff",
            width=len(values),
            height=1,
            count=1,
            dtype="float32",
            crs="EPSG:7850",
            transform=from_origin(500000, 7000010, 10, 10),
            nodata=-9999 if invalid is not None else None,
        ) as dst,
    ):
        dst.write(np.array([values], dtype="float32"), 1)
        if invalid is not None:
            mask = np.full((1, len(values)), 255, dtype=np.uint8)
            mask[0, invalid] = 0
            dst.write_mask(mask)


def test_velocity_display_distinguishes_suppression_from_unknown(tmp_path: Path) -> None:
    module = _load_mask_velocity_by_depth()
    v = tmp_path / "A_V_Max.tif"
    d = tmp_path / "A_d_HR_Max.tif"
    out = tmp_path / "A_V_Max_display.tif"
    _grid(v, [0, 2, 0.125, 0.25, 4, 5, -9999, 7, 8], 4)
    _grid(d, [1, 0, 1, 0.125, 1, 1, 1, -9999, float("nan")], 5)
    original = {p: p.read_bytes() for p in tmp_path.iterdir()}
    assert module.process_velocity_file(v, d, 0.125, "A")
    with rasterio.open(out) as ds:
        np.testing.assert_equal(ds.read(2)[0, :4], [1, 2, 1, 1])
        assert ds.read(1)[0, 0] == 0
        assert (ds.read_masks()[:, :, 4:] == 0).all()
    assert module.process_velocity_file(v, d, 0.125, "A", velocity_threshold=0.25, overwrite=True)
    with rasterio.open(out) as ds:
        np.testing.assert_equal(ds.read(1)[0, :4], [0, 0, 0, 0.25])
        np.testing.assert_equal(ds.read(2)[0, :4], [3, 2, 3, 1])
        assert (ds.read_masks()[:, :, :4] == 255).all()
        assert np.isnan(ds.read()[:, :, 4:]).all()
    assert all(p.read_bytes() == data for p, data in original.items())


def test_velocity_rerun_and_failed_inputs(tmp_path: Path) -> None:
    module = _load_mask_velocity_by_depth()
    v = tmp_path / "A_V_Max.tif"
    d = tmp_path / "A_d_HR_Max.tif"
    out = tmp_path / "A_V_Max_display.tif"
    _grid(v, [3])
    initial = v.read_bytes()
    assert not module.process_velocity_file(v, d, 0.05, "A")
    assert v.read_bytes() == initial
    assert not out.exists()
    _grid(d, [1])
    assert module.process_velocity_file(v, d, 0.05, "A")
    _grid(v, [7])
    assert not module.process_velocity_file(v, d, 0.05, "A")
    assert module.process_velocity_file(v, d, 0.05, "A", overwrite=True)
    assert read_masked_raster_band(out)[0, 0] == 7
    before = out.read_bytes()
    assert not module.process_velocity_file(v, d, float("nan"), "A", overwrite=True)
    (tmp_path / "A_V_Max_original.tif").write_bytes(initial)
    assert not module.process_velocity_file(v, d, 0.05, "A", overwrite=True)
    assert out.read_bytes() == before


def test_uppercase_extension_and_embedded_velocity_token(tmp_path: Path) -> None:
    module = _load_mask_velocity_by_depth()
    v = tmp_path / "A_V_Max_B_V_Max.TIF"
    d = tmp_path / "A_V_Max_B_d_HR_Max.TIF"
    _grid(v, [0, 5, 7])
    _grid(d, [1, 0, 0.125])
    assert module.derive_depth_path(v) == d
    assert module.process_root(tmp_path, 0.125)
    out = tmp_path / "A_V_Max_B_V_Max_display.tif"
    np.testing.assert_equal(read_masked_raster_band(out).data, [[0, 0, 7]])
    np.testing.assert_equal(read_masked_raster_band(out, band=2).data, [[1, 2, 1]])
