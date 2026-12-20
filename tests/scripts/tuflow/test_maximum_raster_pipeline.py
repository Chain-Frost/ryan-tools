"""Drop-in defaults, configurable grouping and GDAL maximum regression tests."""

from __future__ import annotations

import importlib.util
import math
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any, cast

import numpy as np
import pytest

gdal = pytest.importorskip("osgeo.gdal", reason="Requires QGIS 4/Python GDAL bindings")
osr = pytest.importorskip("osgeo.osr")

from ryan_library.functions.gdal.raster_processing import build_vrt
from ryan_library.orchestrators.tuflow import maximum_rasters

SCRIPT = (
    Path(__file__).absolute().parents[3]
    / "ryan-scripts"
    / "TUFLOW-python"
    / "raster_processing"
    / "tuflow_maximum_pipeline.py"
)


def load_pipeline():
    spec = importlib.util.spec_from_file_location("testable_tuflow_maximum_pipeline", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def make_raster(
    path: Path,
    values: np.ndarray,
    *,
    origin_x: float,
    epsg: int = 28350,
    nodata: float = -9999.0,
    data_type: int | None = None,
) -> None:
    driver = gdal.GetDriverByName("GTiff")
    rows, columns = values.shape
    dataset = driver.Create(str(path), columns, rows, 1, gdal.GDT_Float32 if data_type is None else data_type)
    assert dataset is not None
    dataset.SetGeoTransform((origin_x, 1.0, 0.0, 2.0, 0.0, -1.0))
    spatial_reference = osr.SpatialReference()
    spatial_reference.ImportFromEPSG(epsg)
    dataset.SetProjection(spatial_reference.ExportToWkt())
    band = dataset.GetRasterBand(1)
    band.SetNoDataValue(nodata)
    band.WriteArray(values.astype(np.float32))
    dataset.FlushCache()
    dataset = None


def test_original_defaults_produce_original_output_locations(tmp_path: Path) -> None:
    pipeline = load_pipeline()
    assert pipeline.VERSION_NAMES == ("v06", "v07")
    assert pipeline.AEP_NAMES == ("01.0p", "05.0p", "10.0p", "20.0p", "50.0p")
    assert pipeline.GRID_TYPES == ("d_HR_Max", "h_HR_Max", "V_Max", "Z0_Max")
    assert [(group.model, group.extents, group.zone_set) for group in pipeline.DEFAULT_GROUPS] == [
        ("FG", ("FG01", "FG02"), "fg"),
        ("FG03", ("FG03",), "fg"),
    ]
    output = pipeline.output_path("v06", "GD01", "01.0p", "d_HR_Max", False, output_root=tmp_path)
    assert output == tmp_path / "01.0p" / "RTIO_v06_GD01_EXG_CCNear_01.0p_MAXIMUM_04M_d_HR_Max.tif"
    fg_output = pipeline.output_path("v06", "FG", "01.0p", "V_Max", True, output_root=tmp_path)
    assert fg_output == tmp_path / "FG" / "01.0p" / "RTIO_v06_FG_EXG_CCNear_01.0p_MAXIMUM_04M_V_Max-clip.tif"


def test_editable_settings_and_explicit_cli_overrides(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    pipeline = load_pipeline()
    monkeypatch.setattr(pipeline, "DEFAULT_MODELS", ("GD02",))
    monkeypatch.setattr(pipeline, "PROFILE", "efficient")
    monkeypatch.setattr(pipeline, "STRICT_GRID_ALIGNMENT", True)
    monkeypatch.setattr(pipeline, "OVERWRITE", True)
    monkeypatch.setattr(pipeline, "DRY_RUN", True)
    monkeypatch.setattr(pipeline, "BUILD_OVERVIEWS", False)
    monkeypatch.setattr(pipeline, "WRITE_REPORT", False)
    monkeypatch.setattr(pipeline, "PAUSE_ON_EXIT", False)
    monkeypatch.setattr(pipeline, "REPORT_PATH", tmp_path / "selected.xlsx")
    monkeypatch.setattr(sys, "argv", ["tuflow_maximum_pipeline.py"])
    settings = pipeline.parse_args()
    assert settings.models == ("GD02",)
    assert settings.profile == "efficient"
    assert settings.strict_grid_alignment
    assert settings.overwrite
    assert settings.dry_run
    assert settings.no_overviews
    assert settings.no_report
    assert settings.no_pause
    assert settings.report == pipeline.REPORT_PATH
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "tuflow_maximum_pipeline.py",
            "--all-models",
            "--profile",
            "tuflow",
            "--no-strict-grid-alignment",
            "--no-overwrite",
            "--no-dry-run",
            "--overviews",
            "--report-output",
            "--pause",
        ],
    )
    settings = pipeline.parse_args()
    assert settings.models is None
    assert settings.profile == "tuflow"
    assert not settings.strict_grid_alignment
    assert not settings.overwrite
    assert not settings.dry_run
    assert not settings.no_overviews
    assert not settings.no_report
    assert not settings.no_pause


def test_matching_nan_nodata_and_mixed_sentinels(tmp_path: Path) -> None:
    first, second = tmp_path / "a.tif", tmp_path / "b.tif"
    values = np.ones((2, 2))
    make_raster(first, values, origin_x=0, nodata=float("nan"))
    make_raster(second, values, origin_x=0, nodata=float("nan"))
    assert math.isnan(maximum_rasters.inspect_sources((first, second)).nodata)
    dataset = gdal.Open(str(second), gdal.GA_Update)
    assert dataset is not None
    dataset.GetRasterBand(1).SetNoDataValue(-9999.0)
    dataset.FlushCache()
    dataset = None
    with pytest.raises(RuntimeError, match="Source NoData values differ"):
        maximum_rasters.inspect_sources((first, second))


def test_generic_source_group_parser() -> None:
    pipeline = load_pipeline()
    assert pipeline.parse_source_group("main:WEST=WEST01,WEST02").extents == ("WEST01", "WEST02")
    assert pipeline.parse_source_group("fg:FG=FG01,FG02").zone_set == "fg"
    with pytest.raises(ValueError, match="Duplicate"):
        pipeline.parse_source_group("OUT=A,A")


def test_default_group_discovery_and_missing_source_is_error(tmp_path: Path) -> None:
    pipeline = load_pipeline()
    results_root = tmp_path / "results"
    for extent in ("GD01", "FG01", "FG03"):
        folder = results_root / "v06" / extent / "01.0p" / "grids"
        folder.mkdir(parents=True)
        (folder / f"{extent}_d_HR_Max.tif").touch()
    main = maximum_rasters.ZoneCatalog(tmp_path / "main.gpkg", "zones", "Model", {"gd01": "GD01"})
    fg = maximum_rasters.ZoneCatalog(tmp_path / "fg.gpkg", "zones", "Model", {"fg": "FG", "fg03": "FG03"})
    jobs, _ = pipeline.discover_jobs(
        ("v06",),
        ("01.0p",),
        ("d_HR_Max",),
        None,
        main,
        fg,
        input_root=results_root,
        output_root=tmp_path / "out",
    )
    assert [job.model for job in jobs] == ["FG", "FG03", "GD01"]
    combined = next(job for job in jobs if job.model == "FG")
    assert combined.target_aligned
    assert "FG02" in (combined.discovery_error or "")
    assert len(combined.sources) == 1
    assert not next(job for job in jobs if job.model == "FG03").target_aligned
    assert next(job for job in jobs if job.model == "GD01").discovery_error is None


def test_custom_non_fg_composite_discovery(tmp_path: Path) -> None:
    pipeline = load_pipeline()
    results_root = tmp_path / "results"
    for extent in ("A", "B"):
        folder = results_root / "v09" / extent / "02.0p" / "grids"
        folder.mkdir(parents=True)
        (folder / f"grid_{extent}_h_HR_Max.tif").touch()
    main = maximum_rasters.ZoneCatalog(tmp_path / "zones.gpkg", "zones", "Area", {"west": "WEST"})
    jobs, _ = pipeline.discover_jobs(
        ("v09",),
        ("02.0p",),
        ("h_HR_Max",),
        None,
        main,
        None,
        input_root=results_root,
        output_root=tmp_path / "out",
        output_template="{model}_{version}_{aep}_{grid}.tif",
        groups=(pipeline.SourceGroup("WEST", ("A", "B")),),
    )
    assert len(jobs) == 1
    assert jobs[0].output.name == "WEST_v09_02.0p_h_HR_Max.tif"
    assert jobs[0].zones.field_name == "Area"
    assert len(jobs[0].sources) == 2
    assert jobs[0].discovery_error is None


def test_default_vrt_mosaic_retains_last_source_precedence(tmp_path: Path) -> None:
    first, second = tmp_path / "a.tif", tmp_path / "b.tif"
    make_raster(first, np.array([[2, -9999], [5, 7]]), origin_x=0)
    make_raster(second, np.array([[9, 3], [1, 10]]), origin_x=1)
    result = tmp_path / "mosaic.vrt"
    build_vrt([first, second], result, source_nodata=-9999.0, vrt_nodata=-9999.0)
    dataset = gdal.Open(str(result))
    assert dataset is not None
    np.testing.assert_array_equal(dataset.ReadAsArray(), np.array([[2, 9, 3], [5, 1, 10]], dtype=np.float32))
    dataset = None


def test_pixel_function_is_maximum_not_last_source_mosaic(tmp_path: Path) -> None:
    if int(gdal.VersionInfo("VERSION_NUM")) < 3120000:
        pytest.skip("GDAL 3.12+ required")
    first, second = tmp_path / "a.tif", tmp_path / "b.tif"
    make_raster(first, np.array([[2, -9999], [5, 7]]), origin_x=0)
    make_raster(second, np.array([[9, 3], [1, 10]]), origin_x=1)
    result = tmp_path / "maximum.vrt"
    build_vrt(
        [first, second],
        result,
        source_nodata=-9999.0,
        vrt_nodata=-9999.0,
        pixel_function="max",
        resolution="highest",
        strict=True,
    )
    dataset = gdal.Open(str(result))
    assert dataset is not None
    np.testing.assert_array_equal(dataset.ReadAsArray(), np.array([[2, 9, 3], [5, 7, 10]], dtype=np.float32))
    assert dataset.GetGeoTransform() == (0.0, 1.0, 0.0, 2.0, 0.0, -1.0)
    dataset = None


@pytest.mark.parametrize(("nodata", "byte"), [(-9999.0, False), (float("nan"), False), (255.0, True)])
def test_maximum_excludes_explicitly_masked_pixels(tmp_path: Path, nodata: float, byte: bool) -> None:
    if int(gdal.VersionInfo("VERSION_NUM")) < 3120000:
        pytest.skip("GDAL 3.12+ required")
    sources = (tmp_path / "a.tif", tmp_path / "b.tif")
    data_type = gdal.GDT_Byte if byte else gdal.GDT_Float32
    make_raster(sources[0], np.array([[99, 3, 99, nodata]]), origin_x=0, nodata=nodata, data_type=data_type)
    make_raster(sources[1], np.array([[5, 99, 99, 7]]), origin_x=0, nodata=nodata, data_type=data_type)
    signature_before_masks = maximum_rasters.source_signature(sources)
    with gdal.config_option("GDAL_TIFF_INTERNAL_MASK", "NO"):
        for source, flags in zip(sources, [[0, 255, 0, 255], [255, 0, 0, 255]], strict=True):
            dataset = gdal.Open(str(source), gdal.GA_Update)
            dataset.CreateMaskBand(gdal.GMF_PER_DATASET)
            dataset.GetRasterBand(1).GetMaskBand().WriteArray(np.array([flags], dtype=np.uint8))
            dataset = None
    assert all(source.with_suffix(".tif.msk").is_file() for source in sources)
    assert maximum_rasters.source_signature(sources) != signature_before_masks

    zones = maximum_rasters.ZoneCatalog(tmp_path / "zones.gpkg", "zones", "Model", {})
    job = maximum_rasters.Job("v06", "FG", "01.0p", "h_HR_Max", sources, tmp_path / "out.tif", zones)
    maximum, vrt_path = maximum_rasters.create_maximum_vrt(job, maximum_rasters.inspect_sources(sources))
    try:
        band = cast(Any, maximum.GetRasterBand(1))  # pyright: ignore[reportUnknownMemberType] - GDAL SWIG signatures
        np.testing.assert_array_equal(band.ReadAsArray(), [[5, 3, nodata, 7]])
        np.testing.assert_array_equal(band.GetMaskBand().ReadAsArray(), [[255, 255, 0, 255]])
    finally:
        maximum = None
        gdal.Unlink(vrt_path)


def test_reject_known_different_source_crs(tmp_path: Path) -> None:
    first, second = tmp_path / "a.tif", tmp_path / "b.tif"
    make_raster(first, np.ones((2, 2)), origin_x=0, epsg=28350)
    make_raster(second, np.ones((2, 2)), origin_x=0, epsg=28351)
    with pytest.raises(RuntimeError, match="CRS differs"):
        maximum_rasters.inspect_sources((first, second))


def test_publish_failure_restores_previous_raster_overview_pair(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    destination = tmp_path / "result.tif"
    destination_overview = maximum_rasters.overview_path(destination)
    temporary = tmp_path / "new.tif"
    temporary_overview = maximum_rasters.overview_path(temporary)
    destination.write_bytes(b"previous-raster")
    destination_overview.write_bytes(b"previous-overview")
    temporary.write_bytes(b"replacement-raster")
    temporary_overview.write_bytes(b"replacement-overview")

    real_replace = maximum_rasters.os.replace

    def fail_overview_publication(source: Path, target: Path) -> None:
        if source == temporary_overview and target == destination_overview:
            msg = "simulated overview rename failure"
            raise PermissionError(msg)
        real_replace(source, target)

    monkeypatch.setattr(maximum_rasters.os, "replace", fail_overview_publication)
    with pytest.raises(PermissionError, match="simulated"):
        maximum_rasters.publish_output(temporary, destination, build_overviews=True)
    assert destination.read_bytes() == b"previous-raster"
    assert destination_overview.read_bytes() == b"previous-overview"
    assert temporary_overview.read_bytes() == b"replacement-overview"


@pytest.mark.parametrize("mask_owner", ["destination", "temporary"])
def test_publish_refuses_external_mask_without_mutation(tmp_path: Path, mask_owner: str) -> None:
    destination = tmp_path / "result.tif"
    temporary = tmp_path / "new.tif"
    files = {
        destination: b"previous raster",
        maximum_rasters.overview_path(destination): b"previous overview",
        temporary: b"new raster",
        maximum_rasters.overview_path(temporary): b"new overview",
        Path(f"{destination if mask_owner == 'destination' else temporary}.msk"): b"external mask",
    }
    for path, data in files.items():
        path.write_bytes(data)
    with pytest.raises(RuntimeError, match="External mask sidecar"):
        maximum_rasters.publish_output(temporary, destination, build_overviews=True)
    assert {path: path.read_bytes() for path in tmp_path.iterdir()} == files


@pytest.mark.parametrize("overwrite", [False, True])
def test_existing_output_mask_refuses_incremental_processing(tmp_path: Path, overwrite: bool) -> None:
    source = tmp_path / "source.tif"
    zone = tmp_path / "zones.gpkg"
    output = tmp_path / "result.tif"
    source.write_bytes(b"source")
    zone.write_bytes(b"zone")
    output.write_bytes(b"existing raster")
    mask = Path(f"{output}.msk")
    mask.write_bytes(b"existing mask")
    catalog = maximum_rasters.ZoneCatalog(zone, "zones", "Model", {"gd01": "GD01"})
    job = maximum_rasters.Job("v06", "GD01", "01.0p", "V_Max", (source,), output, catalog)
    with pytest.raises(RuntimeError, match="External mask sidecar"):
        maximum_rasters.determine_action(job, "tuflow", False, overwrite)
    assert output.read_bytes() == b"existing raster"
    assert mask.read_bytes() == b"existing mask"


@pytest.mark.parametrize("existing_destination", [False, True])
@pytest.mark.parametrize("pam_owner", ["destination", "temporary"])
def test_publish_refuses_external_pam_without_mutation(
    tmp_path: Path, existing_destination: bool, pam_owner: str
) -> None:
    destination = tmp_path / "result.tif"
    temporary = tmp_path / "new.tif"
    make_raster(temporary, np.ones((2, 2)), origin_x=600000)
    if existing_destination:
        make_raster(destination, np.zeros((2, 2)), origin_x=500000)
        maximum_rasters.overview_path(destination).write_bytes(b"previous overview")
    maximum_rasters.overview_path(temporary).write_bytes(b"new overview")
    owner = destination if pam_owner == "destination" else temporary
    pam = Path(f"{owner}.aux.xml")
    pam.write_text(
        "<PAMDataset><GeoTransform>500010, 1, 0, 2, 0, -1</GeoTransform></PAMDataset>",
        encoding="utf-8",
    )
    if owner.is_file():
        dataset = gdal.Open(str(owner), gdal.GA_ReadOnly)
        assert dataset is not None
        assert dataset.GetGeoTransform()[0] == 500010
        dataset = None

    before = {path: path.read_bytes() for path in tmp_path.iterdir()}
    with pytest.raises(RuntimeError, match="External PAM sidecar"):
        maximum_rasters.publish_output(temporary, destination, build_overviews=True)
    assert {path: path.read_bytes() for path in tmp_path.iterdir()} == before


@pytest.mark.parametrize("existing_destination", [False, True])
@pytest.mark.parametrize("overwrite", [False, True])
def test_existing_or_orphaned_pam_refuses_incremental_processing(
    tmp_path: Path, existing_destination: bool, overwrite: bool
) -> None:
    source = tmp_path / "source.tif"
    zone = tmp_path / "zones.gpkg"
    output = tmp_path / "result.tif"
    source.write_bytes(b"source")
    zone.write_bytes(b"zone")
    if existing_destination:
        output.write_bytes(b"existing raster")
    pam = Path(f"{output}.aux.xml")
    pam.write_text("<PAMDataset/>", encoding="utf-8")
    catalog = maximum_rasters.ZoneCatalog(zone, "zones", "Model", {"gd01": "GD01"})
    job = maximum_rasters.Job("v06", "GD01", "01.0p", "V_Max", (source,), output, catalog)
    before = {path: path.read_bytes() for path in tmp_path.iterdir()}
    with pytest.raises(RuntimeError, match="External PAM sidecar"):
        maximum_rasters.determine_action(job, "tuflow", True, overwrite)
    with pytest.raises(RuntimeError, match="External PAM sidecar"):
        maximum_rasters.build_external_overviews(output, "tuflow")
    with pytest.raises(RuntimeError, match="External PAM sidecar"):
        maximum_rasters.run_build(job, "tuflow", False, "", "")
    assert {path: path.read_bytes() for path in tmp_path.iterdir()} == before


def test_colliding_output_template_is_rejected_before_any_writes(tmp_path: Path) -> None:
    pipeline = load_pipeline()
    root = tmp_path / "results"
    for name in ("GD01", "GD02"):
        folder = root / "v06" / name / "01.0p" / "grids"
        folder.mkdir(parents=True)
        (folder / f"{name}_V_Max.tif").touch()
    catalog = maximum_rasters.ZoneCatalog(
        path=tmp_path / "zones.gpkg",
        layer_name="zones",
        field_name="Model",
        models={"gd01": "GD01", "gd02": "GD02"},
    )
    with pytest.raises(ValueError, match="Multiple maximum-raster jobs target"):
        pipeline.discover_jobs(
            ("v06",),
            ("01.0p",),
            ("V_Max",),
            None,
            catalog,
            None,
            input_root=root,
            output_root=tmp_path / "out",
            output_template="{grid}.tif",
            groups=(),
        )
    assert not (tmp_path / "out").exists()


def test_destination_hard_link_to_unselected_source_is_refused(tmp_path: Path) -> None:
    root = tmp_path / "results"
    own_folder = root / "v06" / "A" / "01.0p" / "grids"
    other_folder = root / "v06" / "B" / "01.0p" / "grids"
    own_folder.mkdir(parents=True)
    other_folder.mkdir(parents=True)
    (own_folder / "A_V_Max.tif").write_bytes(b"selected source")
    other = other_folder / "B_V_Max.tif"
    other.write_bytes(b"unselected source")
    output_root = tmp_path / "out"
    output = output_root / "01.0p" / "A_V_Max.tif"
    output.parent.mkdir(parents=True)
    try:
        output.hardlink_to(other)
    except OSError as error:
        pytest.skip(f"Hard links unavailable on this filesystem: {error}")
    catalog = maximum_rasters.ZoneCatalog(tmp_path / "zones.gpkg", "zones", "Model", {"a": "A"})
    with pytest.raises(ValueError, match="destination aliases an input"):
        maximum_rasters.discover_jobs(
            ("v06",),
            ("01.0p",),
            ("V_Max",),
            None,
            catalog,
            None,
            input_root=root,
            output_root=output_root,
            output_template="{model}_{grid}.tif",
        )
    assert other.read_bytes() == output.read_bytes() == b"unselected source"


def test_shared_vrt_builder_preserves_vsimem_identifier(tmp_path: Path) -> None:
    if int(gdal.VersionInfo("VERSION_NUM")) < 3120000:
        pytest.skip("GDAL 3.12+ required")
    path = tmp_path / "a.tif"
    make_raster(path, np.array([[7, 8], [9, 10]]), origin_x=0)
    vrt_name = "/vsimem/test_maximum_vrt_no_windows_drive.vrt"
    try:
        build_vrt([path], vrt_name, source_nodata=-9999.0, vrt_nodata=-9999.0, pixel_function="max")
        dataset = gdal.Open(vrt_name)
        assert dataset is not None
        np.testing.assert_array_equal(
            dataset.ReadAsArray(),
            np.array([[7, 8], [9, 10]], dtype=np.float32),
        )
        dataset = None
    finally:
        gdal.Unlink(vrt_name)


def test_local_crs_assumption_is_not_copied_from_zone_crs(tmp_path: Path) -> None:
    ogr = pytest.importorskip("osgeo.ogr")

    maximum = gdal.GetDriverByName("MEM").Create("", 2, 2, 1, gdal.GDT_Float32)
    assert maximum is not None
    maximum.SetGeoTransform((500000.0, 1.0, 0.0, 7600002.0, 0.0, -1.0))
    legacy = osr.SpatialReference()
    legacy.SetLocalCS("GDA94_MG")
    maximum.SetProjection(legacy.ExportToWkt())

    source_crs = osr.SpatialReference()
    source_crs.ImportFromEPSG(28350)
    zone_crs = osr.SpatialReference()
    zone_crs.ImportFromEPSG(28351)
    source_crs.SetAxisMappingStrategy(osr.OAMS_TRADITIONAL_GIS_ORDER)
    zone_crs.SetAxisMappingStrategy(osr.OAMS_TRADITIONAL_GIS_ORDER)

    ring = ogr.Geometry(ogr.wkbLinearRing)
    for x, y in (
        (500000, 7600000),
        (500002, 7600000),
        (500002, 7600002),
        (500000, 7600002),
        (500000, 7600000),
    ):
        ring.AddPoint_2D(x, y)
    polygon = ogr.Geometry(ogr.wkbPolygon)
    polygon.AddGeometry(ring)
    polygon.Transform(osr.CoordinateTransformation(source_crs, zone_crs))
    path = tmp_path / "zones.gpkg"
    data = ogr.GetDriverByName("GPKG").CreateDataSource(str(path))
    assert data is not None
    layer = data.CreateLayer("zones", srs=zone_crs, geom_type=ogr.wkbPolygon)
    layer.CreateField(ogr.FieldDefn("Model", ogr.OFTString))
    feature = ogr.Feature(layer.GetLayerDefn())
    feature.SetField("Model", "GD01")
    feature.SetGeometry(polygon)
    assert layer.CreateFeature(feature) == 0
    feature = None
    data = None

    job = maximum_rasters.Job(
        version="v06",
        model="GD01",
        aep="01.0p",
        grid_type="V_Max",
        sources=(tmp_path / "source.tif",),
        output=tmp_path / "result.tif",
        zones=maximum_rasters.ZoneCatalog(path, "zones", "Model", {"gd01": "GD01"}),
    )
    bounds, assumed_wkt = maximum_rasters.clip_bounds_and_crs(maximum, job)
    assert assumed_wkt is not None
    actual_crs = osr.SpatialReference()
    actual_crs.ImportFromWkt(assumed_wkt)
    assert actual_crs.IsSame(source_crs)
    assert not actual_crs.IsSame(zone_crs)
    assert bounds == (500000.0, 7600000.0, 500002.0, 7600002.0)
    maximum = None


def test_grid_alignment_checks_cell_origin_and_resolution() -> None:
    matching = (500000.0, 2.0, 0.0, 7600000.0, 0.0, -2.0)
    assert maximum_rasters.raster_grid_alignment_matches(
        matching,
        (500004.0, 2.0, 0.0, 7599996.0, 0.0, -2.0),
    )
    assert not maximum_rasters.raster_grid_alignment_matches(
        matching,
        (500001.0, 2.0, 0.0, 7600000.0, 0.0, -2.0),
    )
    assert not maximum_rasters.raster_grid_alignment_matches(
        matching,
        (500000.0, 1.0, 0.0, 7600000.0, 0.0, -2.0),
    )


def test_strict_grid_alignment_rejects_offset_rasters(tmp_path: Path) -> None:
    first, second = tmp_path / "a.tif", tmp_path / "b.tif"
    make_raster(first, np.ones((2, 2)), origin_x=0)
    make_raster(second, np.ones((2, 2)), origin_x=0.5)
    assert maximum_rasters.inspect_sources((first, second), strict_alignment=False)
    with pytest.raises(RuntimeError, match="grid resolution or origin is misaligned"):
        maximum_rasters.inspect_sources((first, second), strict_alignment=True)


def test_incremental_signature_tracks_legacy_crs_and_zone_field(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source.tif"
    zone = tmp_path / "zones.gpkg"
    output = tmp_path / "maximum.tif"
    source.write_bytes(b"source")
    zone.write_bytes(b"zone")
    output.write_bytes(b"previous-output")
    catalog = maximum_rasters.ZoneCatalog(zone, "zones", "Model", {"gd01": "GD01"})
    job = maximum_rasters.Job(
        version="v06",
        model="GD01",
        aep="01.0p",
        grid_type="V_Max",
        sources=(source,),
        output=output,
        zones=catalog,
    )
    metadata = {
        "TUFLOW_MAX_ALGORITHM": maximum_rasters.ALGORITHM_ID,
        "TUFLOW_SOURCE_SIGNATURE": maximum_rasters.source_signature(job.sources),
        "TUFLOW_ZONE_SIGNATURE": maximum_rasters.zone_signature(zone),
        "TUFLOW_MODEL_ZONE": job.model,
        "TUFLOW_AEP": job.aep,
        "TUFLOW_STORAGE_PROFILE": "tuflow",
        "TUFLOW_STRICT_ALIGNMENT": "False",
        "TUFLOW_LEGACY_LOCAL_CRS": job.legacy_local_crs,
        "TUFLOW_ZONE_FIELD": job.zones.field_name,
    }

    def fake_output_metadata(_path: Path) -> dict[str, str]:
        return metadata

    monkeypatch.setattr(maximum_rasters, "output_metadata", fake_output_metadata)

    unchanged = maximum_rasters.determine_action(job, "tuflow", False, False)
    assert unchanged[0] == "skip"

    other_crs = replace(job, legacy_local_crs="EPSG:28351")
    changed_crs = maximum_rasters.determine_action(other_crs, "tuflow", False, False)
    assert changed_crs[0] == "rebuild"
    assert "TUFLOW_LEGACY_LOCAL_CRS" in changed_crs[1]

    other_zone_field = replace(job, zones=replace(catalog, field_name="Zone"))
    changed_zone_field = maximum_rasters.determine_action(
        other_zone_field,
        "tuflow",
        False,
        False,
    )
    assert changed_zone_field[0] == "rebuild"
    assert "TUFLOW_ZONE_FIELD" in changed_zone_field[1]


def test_report_publication_refuses_replacement(tmp_path: Path) -> None:
    report = tmp_path / "summary.xlsx"
    assert maximum_rasters.write_report(report, [], [], [])
    original = report.read_bytes()
    assert original.startswith(b"PK")
    with pytest.raises(FileExistsError, match="Report already exists"):
        maximum_rasters.write_report(report, [], [], [])
    assert report.read_bytes() == original
    assert list(tmp_path.iterdir()) == [report]


def test_report_publication_preserves_late_arrival(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from openpyxl import Workbook

    report = tmp_path / "summary.xlsx"
    original_save = Workbook.save

    def save_then_create(workbook: Workbook, path: Path) -> None:
        original_save(workbook, path)
        report.write_bytes(b"concurrent report")

    monkeypatch.setattr(Workbook, "save", save_then_create)
    with pytest.raises(FileExistsError):
        maximum_rasters.write_report(report, [], [], [])
    assert report.read_bytes() == b"concurrent report"
    assert list(tmp_path.iterdir()) == [report]


def test_report_save_failure_leaves_no_partial_output(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from openpyxl import Workbook

    report = tmp_path / "summary.xlsx"

    def fail_save(_workbook: Workbook, path: Path) -> None:
        path.write_bytes(b"partial")
        msg = "simulated workbook write failure"
        raise OSError(msg)

    monkeypatch.setattr(Workbook, "save", fail_save)
    with pytest.raises(OSError, match="simulated workbook write failure"):
        maximum_rasters.write_report(report, [], [], [])
    assert not list(tmp_path.iterdir())


def test_dry_run_refuses_existing_report_before_discovery(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pipeline = load_pipeline()
    report = tmp_path / "summary.xlsx"
    report.write_bytes(b"previous report")
    monkeypatch.setattr(
        sys, "argv", ["tuflow_maximum_pipeline.py", "--dry-run", "--report", str(report), "--overwrite"]
    )

    def unexpected_discovery(*_args: object, **_kwargs: object) -> None:
        pytest.fail("Report collision must be rejected before discovery.")

    monkeypatch.setattr(pipeline, "load_zone_catalog", unexpected_discovery)
    assert pipeline.main(pipeline.parse_args()) == 1
    assert report.read_bytes() == b"previous report"


def test_wrapper_supports_automation_no_pause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pipeline = load_pipeline()
    monkeypatch.setattr(sys, "argv", ["tuflow_maximum_pipeline.py", "--no-pause"])
    args = pipeline.parse_args()
    assert args.no_pause is True
