"""TUFLOW terrain source precedence and GDAL reprojection tests."""

import json
from hashlib import sha256
from pathlib import Path

import numpy as np
import pytest
import rasterio
from numpy.typing import NDArray
from rasterio.crs import CRS
from rasterio.transform import from_origin
from shapely.geometry import box

from ryan_library.orchestrators.tuflow.initialiser.model_terrain import set_model_terrain


def _terrain(path: Path, epsg: int) -> None:
    transform = from_origin(115.0, -31.0, 0.0003, 0.0003) if epsg == 4326 else from_origin(300000, 6500000, 30, 30)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=10,
        width=10,
        count=1,
        crs=CRS.from_epsg(epsg),
        transform=transform,
        dtype="float32",
        nodata=-9999.0,
    ) as output:
        output.write(np.full((10, 10), 123, dtype="float32"), 1)


def _project(tmp_path: Path) -> Path:
    project = tmp_path / "project"
    model = project / "model"
    model.mkdir(parents=True)
    (model / "GEOM_01.tgc").write_text(
        "Set Zpts == 2000\n! Read GRID Zpts == ..\\terrain\\YOUR_DEM.tif\n",
        encoding="utf-8",
    )
    return project


def test_tuflow_reads_low_priority_first_and_highest_last(tmp_path: Path) -> None:
    project = _project(tmp_path)
    lidar = tmp_path / "lidar.tif"
    srtm = tmp_path / "srtm.tif"
    _terrain(lidar, 28350)
    _terrain(srtm, 28350)
    set_model_terrain(project_dir=project, sources=[lidar, srtm], target_crs=CRS.from_epsg(28350))
    text = (project / "model" / "GEOM_01.tgc").read_text(encoding="utf-8")
    assert text.index(str(srtm.resolve())) < text.index(str(lidar.resolve()))
    assert "priority 2" in text
    assert "priority 1" in text
    assert "YOUR_DEM" not in text


def test_geographic_fallback_is_reprojected_for_tuflow(tmp_path: Path) -> None:
    project = _project(tmp_path)
    lidar = tmp_path / "lidar.tif"
    srtm = tmp_path / "geographic.tif"
    _terrain(lidar, 28350)
    _terrain(srtm, 4326)
    set_model_terrain(project_dir=project, sources=[lidar, srtm], target_crs=CRS.from_epsg(28350))
    prepared = project / "terrain" / "prepared" / "terrain_priority_002_reprojected.tif"
    assert prepared.exists()
    with rasterio.open(prepared) as raster:
        assert raster.crs == CRS.from_epsg(28350)
        assert raster.count == 1
        valid = raster.read_masks(1) > 0
        assert np.any(valid)
        np.testing.assert_allclose(raster.read(1)[valid], 123, atol=1e-5, rtol=0)
    text = (project / "model" / "GEOM_01.tgc").read_text(encoding="utf-8")
    assert text.index("terrain_priority_002_reprojected") < text.index(str(lidar.resolve()))


def _native_raster(path: Path, values: NDArray[np.float64], resolution: float) -> None:
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=values.shape[0],
        width=values.shape[1],
        count=1,
        crs=CRS.from_epsg(28350),
        transform=from_origin(0, 100, resolution, resolution),
        dtype="float32",
        nodata=-9999.0,
    ) as dataset:
        dataset.write(values.astype("float32"), 1)


def test_model_footprint_crop_preserves_native_values_and_priority(tmp_path: Path) -> None:
    project = _project(tmp_path)
    lidar = tmp_path / "lidar.tif"
    srtm = tmp_path / "srtm.tif"
    high = np.full((100, 100), 20.0)
    high[:, :50] = -9999
    high[42, 62] = -9999
    _native_raster(lidar, high, 1)
    _native_raster(srtm, np.full((10, 10), 10.0), 10)
    sources = [lidar, srtm]
    before = [sha256(path.read_bytes()).hexdigest() for path in sources]

    set_model_terrain(
        project_dir=project,
        sources=sources,
        target_crs=CRS.from_epsg(28350),
        footprint=box(25, 25, 75, 75),
        outer_margin_m=5,
        seam_buffer_m=0,
        planning_resolution_m=10,
    )

    prepared = project / "terrain" / "prepared"
    manifest = json.loads((prepared / "terrain_crop_manifest.json").read_text(encoding="utf-8"))
    assert manifest["crop_bounds"] == [20, 20, 80, 80]
    assert manifest["coverage_qa"]["uncertified_native_planning_cells"] == 0
    assert [item["priority"] for item in manifest["layers"]] == [2, 1]
    text = (project / "model" / "GEOM_01.tgc").read_text(encoding="utf-8")
    assert text.index("001_srtm_cropped") < text.index("002_lidar_cropped")
    for item, original in zip(manifest["layers"], reversed(sources), strict=True):
        with rasterio.open(project / item["output"]) as written, rasterio.open(original) as raw:
            assert written.res == raw.res
            assert written.crs == raw.crs
            assert written.nodata == raw.nodata
            window = raw.window(*written.bounds)
            expected = raw.read(1, window=window)
            valid = written.read_masks(1) > 0
            np.testing.assert_array_equal(written.read(1)[valid], expected[valid])
    with rasterio.open(project / manifest["layers"][0]["output"]) as fallback:
        assert next(fallback.sample([(62.5, 57.5)]))[0] == 10
    assert [sha256(path.read_bytes()).hexdigest() for path in sources] == before


def test_crop_refuses_uncertified_native_gap_before_tgc_update(tmp_path: Path) -> None:
    project = _project(tmp_path)
    source = tmp_path / "source.tif"
    data = np.ones((100, 100))
    data[45, 45] = -9999
    _native_raster(source, data, 1)
    tgc = project / "model" / "GEOM_01.tgc"
    original = tgc.read_bytes()
    with pytest.raises(ValueError, match="required native coverage could not be certified"):
        set_model_terrain(
            project_dir=project,
            sources=[source],
            target_crs=CRS.from_epsg(28350),
            footprint=box(20, 20, 80, 80),
            outer_margin_m=0,
        )
    assert tgc.read_bytes() == original
    assert not (project / "terrain" / "prepared" / "terrain_crop_manifest.json").exists()


def test_crop_rejects_mixed_crs_instead_of_resampling(tmp_path: Path) -> None:
    project = _project(tmp_path)
    source = tmp_path / "geographic.tif"
    _terrain(source, 4326)
    with pytest.raises(ValueError, match="Terrain CRS must be"):
        set_model_terrain(
            project_dir=project,
            sources=[source],
            target_crs=CRS.from_epsg(28350),
            footprint=box(20, 20, 80, 80),
            outer_margin_m=0,
        )
    assert not (project / "terrain" / "prepared").exists()
