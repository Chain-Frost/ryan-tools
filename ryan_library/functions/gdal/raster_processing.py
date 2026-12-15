# ryan_library/functions/gdal/raster_processing.py
"""Low-level, Python-native GDAL operations used by the raster workflows.

The helpers in this module deliberately avoid QGIS/OSGeo4W executable paths
and subprocess calls. They operate through the installed ``osgeo`` bindings,
raise Python exceptions on GDAL failures, and verify newly created rasters
before returning them to an orchestrator.

``RasterProfile`` controls only storage characteristics; both profiles are
lossless. ``tuflow`` prioritises broad TUFLOW/GeoTIFF compatibility, while
``efficient`` opts into tiled ZSTD compression and sparse blocks.
"""

__lazy_modules__: list[str] = ["numpy", "osgeo"]

# pyright: reportMissingTypeStubs=false, reportUnknownArgumentType=false
# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false

import os
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import numpy as np
from loguru import logger
from osgeo import gdal, ogr

from ryan_library.functions.gdal.vector_conversion import VectorFormat, resolve_vector_format

RasterProfile = Literal["tuflow", "efficient"]
OverviewResampling = Literal["nearest", "average", "bilinear", "cubic", "mode"]

DEFAULT_OVERVIEW_LEVELS: tuple[int, ...] = (2, 4, 8, 16, 32)


def read_raster_band(
    raster: str | Path,
    *,
    band: int = 1,
    window: tuple[int, int, int, int] | None = None,
) -> np.ndarray:
    """Read one raster band through GDAL without Rasterio's NumPy shape shim.

    Args:
        raster: Raster path supported by GDAL.
        band: One-based band number.
        window: Optional ``(x_offset, y_offset, width, height)`` window.

    Returns:
        A NumPy array containing the requested raster cells.
    """
    if band < 1:
        msg = "band must be one or greater."
        raise ValueError(msg)

    raster_path: Path = Path(raster).absolute()
    with gdal.ExceptionMgr():
        dataset = gdal.Open(str(raster_path), gdal.GA_ReadOnly)
        if dataset is None:
            msg = f"GDAL could not open {raster_path}"
            raise RuntimeError(msg)
        if band > dataset.RasterCount:
            msg = f"Raster {raster_path} has {dataset.RasterCount} band(s); requested band {band}."
            raise ValueError(msg)

        source_band = dataset.GetRasterBand(band)
        if window is None:
            values = source_band.ReadAsArray()
        else:
            x_offset, y_offset, width, height = window
            if x_offset < 0 or y_offset < 0 or width < 1 or height < 1:
                msg = "Raster window offsets must be non-negative and dimensions must be positive."
                raise ValueError(msg)
            if x_offset + width > dataset.RasterXSize or y_offset + height > dataset.RasterYSize:
                msg = f"Raster window {window} lies outside {raster_path}."
                raise ValueError(msg)
            values = source_band.ReadAsArray(x_offset, y_offset, width, height)
        dataset = None

    if values is None:
        msg = f"GDAL could not read band {band} from {raster_path}"
        raise RuntimeError(msg)
    return np.asarray(values)


def read_masked_raster_band(
    raster: str | Path,
    *,
    band: int = 1,
    window: tuple[int, int, int, int] | None = None,
) -> np.ma.MaskedArray:
    """Read one raster band and apply its GDAL validity mask."""
    if band < 1:
        msg = "band must be one or greater."
        raise ValueError(msg)

    raster_path: Path = Path(raster).absolute()
    with gdal.ExceptionMgr():
        dataset = gdal.Open(str(raster_path), gdal.GA_ReadOnly)
        if dataset is None:
            msg = f"GDAL could not open {raster_path}"
            raise RuntimeError(msg)
        if band > dataset.RasterCount:
            msg = f"Raster {raster_path} has {dataset.RasterCount} band(s); requested band {band}."
            raise ValueError(msg)

        source_band = dataset.GetRasterBand(band)
        mask_band = source_band.GetMaskBand()
        if window is None:
            values = source_band.ReadAsArray()
            validity = mask_band.ReadAsArray()
        else:
            x_offset, y_offset, width, height = window
            if x_offset < 0 or y_offset < 0 or width < 1 or height < 1:
                msg = "Raster window offsets must be non-negative and dimensions must be positive."
                raise ValueError(msg)
            if x_offset + width > dataset.RasterXSize or y_offset + height > dataset.RasterYSize:
                msg = f"Raster window {window} lies outside {raster_path}."
                raise ValueError(msg)
            values = source_band.ReadAsArray(x_offset, y_offset, width, height)
            validity = mask_band.ReadAsArray(x_offset, y_offset, width, height)
        dataset = None

    if values is None or validity is None:
        msg = f"GDAL could not read band {band} and its validity mask from {raster_path}"
        raise RuntimeError(msg)
    return np.ma.array(data=np.asarray(values), mask=np.asarray(validity) == 0, copy=False)


@dataclass(frozen=True, slots=True)
class GdalConcurrency:
    """Describe how CPU capacity is divided across a GDAL batch.

    Attributes:
        workers: Number of files or mosaics that may be processed concurrently.
        threads_per_dataset: Value passed to GDAL's ``NUM_THREADS`` setting.
        cpu_count: Logical CPU count detected when the plan was created.
    """

    workers: int
    threads_per_dataset: str
    cpu_count: int


def plan_gdal_concurrency(file_count: int, requested_workers: int | None = None) -> GdalConcurrency:
    """Allocate CPUs without allowing every concurrent job to use every CPU.

    A single input receives ``ALL_CPUS`` as requested. For a batch, the
    available logical CPUs are divided across the active workers. For example,
    4 files on an 8-CPU machine use 4 workers with 2 GDAL threads each.

    Args:
        file_count: Number of independent files or mosaic groups in the batch.
        requested_workers: Optional upper limit for concurrent jobs.

    Returns:
        The worker count and per-dataset GDAL thread setting.
    """
    if file_count < 1:
        return GdalConcurrency(workers=0, threads_per_dataset="1", cpu_count=max(1, os.cpu_count() or 1))

    cpu_count: int = max(1, os.cpu_count() or 1)
    if file_count == 1:
        # Avoid an outer worker pool when GDAL itself can parallelise the one dataset.
        return GdalConcurrency(workers=1, threads_per_dataset="ALL_CPUS", cpu_count=cpu_count)

    worker_limit: int = cpu_count if requested_workers is None else max(1, requested_workers)
    workers: int = min(file_count, worker_limit)
    threads_per_dataset = str(max(1, cpu_count // workers))
    return GdalConcurrency(workers=workers, threads_per_dataset=threads_per_dataset, cpu_count=cpu_count)


def geotiff_creation_options(profile: RasterProfile, threads: str) -> list[str]:
    """Return lossless GeoTIFF creation options for the selected profile.

    Args:
        profile: ``tuflow`` for conservative DEFLATE output or ``efficient``
            for tiled ZSTD output with sparse zero blocks.
        threads: GDAL thread value, normally ``ALL_CPUS`` or a positive integer
            encoded as a string.

    Raises:
        ValueError: If an unknown profile is supplied.
    """
    common: list[str] = ["BIGTIFF=IF_SAFER", f"NUM_THREADS={threads}"]
    if profile == "tuflow":
        # Conservative GeoTIFF: widely supported DEFLATE, normal strips, and allocated zero blocks.
        return ["COMPRESS=DEFLATE", "PREDICTOR=2", *common]
    if profile == "efficient":
        # Still lossless, but requires readers whose GDAL/libtiff build supports ZSTD.
        return [
            "COMPRESS=ZSTD",
            "PREDICTOR=2",
            "ZSTD_LEVEL=9",
            "TILED=YES",
            "BLOCKXSIZE=512",
            "BLOCKYSIZE=512",
            "SPARSE_OK=TRUE",
            *common,
        ]
    msg = f"Unsupported raster profile: {profile}"
    raise ValueError(msg)


def translate_to_geotiff(
    source: Path,
    output: Path,
    *,
    profile: RasterProfile = "tuflow",
    threads: str = "ALL_CPUS",
    nodata: float | None = None,
    overwrite: bool = False,
) -> Path:
    """Convert any GDAL-readable raster to a verified, lossless GeoTIFF.

    Dataset statistics are calculated during translation. The output parent
    directory is created automatically, but an existing output is protected
    unless ``overwrite`` is true.

    Args:
        source: Input raster supported by the installed GDAL drivers.
        output: Destination ``.tif`` path.
        profile: GeoTIFF storage profile.
        threads: GDAL compression thread setting.
        nodata: Optional NoData value assigned to every output band.
        overwrite: Permit replacement of an existing output.

    Returns:
        The absolute destination path.
    """
    source = source.absolute()
    output = output.absolute()
    if source == output or (source.exists() and output.exists() and source.samefile(output)):
        msg = f"Input and output paths are identical: {source}"
        raise ValueError(msg)
    if output.exists() and not overwrite:
        msg = f"Output already exists: {output}"
        raise FileExistsError(msg)

    output.parent.mkdir(parents=True, exist_ok=True)
    options = gdal.TranslateOptions(
        format="GTiff",
        creationOptions=geotiff_creation_options(profile, threads),
        stats=True,
        noData=nodata,
    )
    logger.debug("Translating raster {} to {} with profile {}", source, output, profile)
    with gdal.ExceptionMgr():
        dataset = gdal.Translate(str(output), str(source), options=options)
        if dataset is None:
            msg = f"GDAL could not translate {source}"
            raise RuntimeError(msg)
        dataset.FlushCache()
        # Releasing the dataset commits and closes the output before verification.
        dataset = None
        _verify_raster(output)
    logger.info(f"Created GeoTIFF: {output}")
    return output


def build_external_overviews(
    raster: Path,
    *,
    levels: Sequence[int] = DEFAULT_OVERVIEW_LEVELS,
    resampling: OverviewResampling = "nearest",
    profile: RasterProfile = "tuflow",
    threads: str = "ALL_CPUS",
    refresh: bool = False,
) -> Path:
    """Build or refresh an external ``.ovr`` overview sidecar.

    The source is opened read-only, which makes GDAL place the overview levels
    in ``<raster>.ovr`` rather than modifying the TIFF. An existing sidecar is
    reused when it is newer than the source and contains at least the requested
    number of levels.

    Args:
        raster: Source GeoTIFF.
        levels: Integer decimation factors such as ``(2, 4, 8, 16)``.
        resampling: Sampling algorithm used to produce smaller levels.
        profile: Compression profile used for the overview sidecar.
        threads: GDAL overview thread setting.
        refresh: Rebuild even when the current sidecar passes freshness checks.

    Returns:
        The external ``.ovr`` path.
    """
    raster = raster.absolute()
    overview = Path(f"{raster}.ovr")
    requested_levels: tuple[int, ...] = tuple(level for level in levels if level > 1)
    if not requested_levels:
        msg = "At least one overview level greater than 1 is required."
        raise ValueError(msg)
    if not refresh and _external_overviews_are_current(raster, overview, len(requested_levels)):
        logger.info(f"External overviews are current: {overview}")
        return overview

    config: dict[str, str] = {
        "COMPRESS_OVERVIEW": "DEFLATE" if profile == "tuflow" else "ZSTD",
        "PREDICTOR_OVERVIEW": "2",
        "BIGTIFF_OVERVIEW": "IF_SAFER",
        "GDAL_NUM_THREADS": threads,
        "SPARSE_OK_OVERVIEW": "NO" if profile == "tuflow" else "YES",
    }
    logger.debug("Building external overviews for {} at levels {}", raster, requested_levels)
    with gdal.ExceptionMgr(), gdal.config_options(config):
        # Read-only access is intentional: update access can create internal overviews.
        dataset = gdal.Open(str(raster), gdal.GA_ReadOnly)
        if dataset is None:
            msg = f"GDAL could not open {raster}"
            raise RuntimeError(msg)
        result = dataset.BuildOverviews(resampling.upper(), list(requested_levels))
        dataset = None
        if result != gdal.CE_None:
            msg = f"GDAL failed to build overviews for {raster} (error {result})"
            raise RuntimeError(msg)
    if not overview.is_file():
        msg = f"GDAL did not create the expected external overview: {overview}"
        raise RuntimeError(msg)
    logger.info(f"Created external overviews: {overview}")
    return overview


def build_vrt(
    input_files: Sequence[Path],
    output: Path | str,
    *,
    output_bounds: tuple[float, float, float, float] | None = None,
    output_srs: str | None = None,
    source_nodata: float | None = None,
    vrt_nodata: float | None = None,
    pixel_function: str | None = None,
    resolution: Literal["highest", "lowest", "average", "user"] | None = None,
    x_res: float | None = None,
    y_res: float | None = None,
    target_aligned_pixels: bool = False,
    resample_alg: int | None = None,
    strict: bool = False,
) -> Path:
    """Build a virtual mosaic or optional overlapping-pixel reduction.

    GDAL 3.12+ supports pixel functions such as ``max`` for true cell-wise
    reduction of overlaps. Without a pixel function, later sources take
    precedence as in the original mosaic workflow.

    The VRT references its input files; callers must keep those files available
    until any subsequent translation has finished.

    Args:
        input_files: Ordered source rasters included in the mosaic.
        output: Destination ``.vrt`` path.
        output_bounds: Optional ``(xmin, ymin, xmax, ymax)`` crop bounds.
        output_srs: Optional CRS assigned to the VRT, such as ``EPSG:7851``.
        source_nodata: Optional source value treated as NoData.
        vrt_nodata: Optional NoData value exposed by the VRT.

    Returns:
        The absolute VRT path for filesystem destinations; VSI outputs are
        written using their exact GDAL virtual path string.
    """
    if not input_files:
        msg = "At least one input raster is required to build a VRT."
        raise ValueError(msg)
    if pixel_function is not None and int(gdal.VersionInfo("VERSION_NUM")) < 3120000:
        msg = "Pixel-function VRTs require GDAL 3.12 or later (QGIS 4 Python GDAL environment)."
        raise RuntimeError(msg)
    if resolution == "user" and (x_res is None or y_res is None):
        msg = "User VRT resolution requires both x_res and y_res."
        raise ValueError(msg)
    # GDAL VSI paths are virtual, POSIX-looking identifiers even on Windows.
    # Convert to a host Path only for ordinary files; Path.absolute() would
    # corrupt "/vsimem/" into a drive-qualified Windows filesystem path.
    output_text = str(output)
    if not output_text.startswith("/vsi"):
        output_path = Path(output).absolute()
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_text = str(output_path)
    logger.debug("Building VRT {} from {} inputs", output_text, len(input_files))
    # Older GDAL bindings reject pixelFunction even when its value is None.
    # The version-dependent SWIG keyword is intentionally dynamic.
    pixel_options: dict[str, Any] = {"pixelFunction": pixel_function} if pixel_function is not None else {}
    options = gdal.BuildVRTOptions(
        outputBounds=output_bounds,
        outputSRS=output_srs,
        srcNodata=source_nodata,
        VRTNodata=vrt_nodata,
        resolution=resolution,
        xRes=x_res,
        yRes=y_res,
        targetAlignedPixels=target_aligned_pixels,
        resampleAlg=resample_alg,
        strict=strict,
        **pixel_options,
    )
    with gdal.ExceptionMgr():
        dataset = gdal.BuildVRT(output_text, [str(path.absolute()) for path in input_files], options=options)
        if dataset is None:
            msg = f"GDAL could not build VRT {output}"
            raise RuntimeError(msg)
        dataset.FlushCache()
        dataset = None
    logger.info("Created VRT: {}", output_text)
    return Path(output_text)


def calculate_flood_extent(
    input_file: Path,
    output_raster: Path,
    cutoff: float,
    *,
    input_band: int = 1,
    profile: RasterProfile = "tuflow",
    threads: str = "ALL_CPUS",
    overwrite: bool = False,
) -> Path:
    """Create a Byte flood mask from the first band of a depth raster.

    Cells greater than or equal to ``cutoff`` receive value 1. Cells below the
    cutoff receive value 0, which is also assigned as the output NoData value.
    Input NoData cells remain masked through the source band's GDAL validity
    mask.

    Args:
        input_file: Source depth raster.
        output_raster: Destination flood-mask GeoTIFF.
        cutoff: Minimum depth treated as flooded.
        input_band: One-based source band used for the threshold calculation.
        profile: GeoTIFF storage profile.
        threads: GDAL compression thread setting.
        overwrite: Permit replacement of an existing mask.

    Returns:
        The absolute flood-mask path.
    """
    input_file = input_file.absolute()
    output_raster = output_raster.absolute()
    if input_file == output_raster or (
        input_file.exists() and output_raster.exists() and input_file.samefile(output_raster)
    ):
        msg = f"Input and output paths are identical: {input_file}"
        raise ValueError(msg)
    if output_raster.exists() and not overwrite:
        msg = f"Output already exists: {output_raster}"
        raise FileExistsError(msg)
    output_raster.parent.mkdir(parents=True, exist_ok=True)
    if input_band < 1:
        msg = "input_band must be one or greater."
        raise ValueError(msg)
    logger.debug("Calculating flood extent for {} at cutoff {}", input_file, cutoff)
    with gdal.ExceptionMgr():
        source = gdal.Open(str(input_file), gdal.GA_ReadOnly)
        if source is None:
            msg = f"GDAL could not open {input_file}"
            raise RuntimeError(msg)
        if input_band > source.RasterCount:
            msg = f"Raster {input_file} has {source.RasterCount} band(s); requested band {input_band}."
            raise ValueError(msg)

        source_band = source.GetRasterBand(input_band)
        source_mask = source_band.GetMaskBand()
        driver = gdal.GetDriverByName("GTiff")
        destination = driver.Create(
            str(output_raster),
            source.RasterXSize,
            source.RasterYSize,
            1,
            gdal.GDT_Byte,
            options=geotiff_creation_options(profile, threads),
        )
        if destination is None:
            msg = f"GDAL could not create {output_raster}"
            raise RuntimeError(msg)
        destination.SetGeoTransform(source.GetGeoTransform())
        destination.SetProjection(source.GetProjection())
        destination_band = destination.GetRasterBand(1)
        destination_band.SetNoDataValue(0)

        block_width, block_height = source_band.GetBlockSize()
        chunk_width = block_width if block_width > 0 else min(source.RasterXSize, 1024)
        chunk_height = block_height if block_height > 0 else min(source.RasterYSize, 1024)
        for y_offset in range(0, source.RasterYSize, chunk_height):
            height = min(chunk_height, source.RasterYSize - y_offset)
            for x_offset in range(0, source.RasterXSize, chunk_width):
                width = min(chunk_width, source.RasterXSize - x_offset)
                values = source_band.ReadAsArray(x_offset, y_offset, width, height)
                validity = source_mask.ReadAsArray(x_offset, y_offset, width, height)
                if values is None or validity is None:
                    msg = f"GDAL could not read flood extent source data from {input_file}"
                    raise RuntimeError(msg)
                flood_mask = np.where(
                    (np.asarray(validity) != 0) & (np.asarray(values) >= cutoff),
                    1,
                    0,
                ).astype(np.uint8, copy=False)
                destination_band.WriteArray(flood_mask, x_offset, y_offset)

        destination.FlushCache()
        destination = None
        source = None
        _verify_raster(output_raster)
    logger.info(f"Created flood extent raster: {output_raster}")
    return output_raster


def sieve_raster(
    input_raster: Path,
    output_raster: Path,
    *,
    threshold_pixels: int = 8,
    connectedness: Literal[4, 8] = 8,
    profile: RasterProfile = "tuflow",
    threads: str = "ALL_CPUS",
    overwrite: bool = False,
) -> Path:
    """Remove raster regions smaller than a pixel-count threshold.

    This is the Python equivalent of ``gdal_sieve``. The first source band is
    sieved with all classification pixels participating, while georeferencing,
    data type, and NoData metadata are retained. Including background pixels is
    necessary for small foreground regions to be replaced by that background.
    """
    if threshold_pixels < 1:
        msg = "threshold_pixels must be one or greater."
        raise ValueError(msg)
    if connectedness not in (4, 8):
        msg = "connectedness must be 4 or 8."
        raise ValueError(msg)
    input_raster = input_raster.absolute()
    output_raster = output_raster.absolute()
    if output_raster.exists() and not overwrite:
        msg = f"Output already exists: {output_raster}"
        raise FileExistsError(msg)

    with gdal.ExceptionMgr():
        source = gdal.Open(str(input_raster), gdal.GA_ReadOnly)
        if source is None:
            msg = f"GDAL could not open {input_raster}"
            raise RuntimeError(msg)
        source_band = source.GetRasterBand(1)
        driver = gdal.GetDriverByName("GTiff")
        output_raster.parent.mkdir(parents=True, exist_ok=True)
        destination = driver.Create(
            str(output_raster),
            source.RasterXSize,
            source.RasterYSize,
            1,
            source_band.DataType,
            options=geotiff_creation_options(profile, threads),
        )
        if destination is None:
            msg = f"GDAL could not create {output_raster}"
            raise RuntimeError(msg)
        destination.SetGeoTransform(source.GetGeoTransform())
        destination.SetProjection(source.GetProjection())
        destination_band = destination.GetRasterBand(1)
        nodata = source_band.GetNoDataValue()
        if nodata is not None:
            destination_band.SetNoDataValue(nodata)
        result = gdal.SieveFilter(
            source_band,
            None,
            destination_band,
            threshold_pixels,
            connectedness,
        )
        destination.FlushCache()
        destination = None
        source = None
        if result != gdal.CE_None:
            msg = f"GDAL failed to sieve {input_raster} (error {result})"
            raise RuntimeError(msg)
        _verify_raster(output_raster)
    logger.info(f"Created sieved raster: {output_raster}")
    return output_raster


def set_raster_nodata(raster: Path, nodata: float, *, bands: Sequence[int] | None = None) -> Path:
    """Assign NoData metadata to selected bands of an existing raster in place.

    Pixel values are not changed. This is equivalent to ``gdal_edit
    -a_nodata`` and therefore requires a driver that supports update access.
    """
    raster = raster.absolute()
    with gdal.ExceptionMgr():
        dataset = gdal.Open(str(raster), gdal.GA_Update)
        if dataset is None:
            msg = f"GDAL could not open {raster} for update"
            raise RuntimeError(msg)
        selected_bands = tuple(bands) if bands is not None else tuple(range(1, dataset.RasterCount + 1))
        for band_number in selected_bands:
            if band_number < 1 or band_number > dataset.RasterCount:
                msg = f"Band {band_number} does not exist in {raster}"
                raise ValueError(msg)
            dataset.GetRasterBand(band_number).SetNoDataValue(nodata)
        dataset.FlushCache()
        dataset = None
    logger.info(f"Set NoData={nodata:g} on {raster}")
    return raster


def clear_raster_nodata(raster: Path, *, bands: Sequence[int] | None = None) -> Path:
    """Remove NoData metadata from selected bands without changing pixel values."""
    raster = raster.absolute()
    with gdal.ExceptionMgr():
        dataset = gdal.Open(str(raster), gdal.GA_Update)
        if dataset is None:
            msg = f"GDAL could not open {raster} for update"
            raise RuntimeError(msg)
        selected_bands = tuple(bands) if bands is not None else tuple(range(1, dataset.RasterCount + 1))
        for band_number in selected_bands:
            if band_number < 1 or band_number > dataset.RasterCount:
                msg = f"Band {band_number} does not exist in {raster}"
                raise ValueError(msg)
            band = dataset.GetRasterBand(band_number)
            if band.GetNoDataValue() is not None:
                band.DeleteNoDataValue()
        dataset.FlushCache()
        dataset = None
    logger.info("Cleared NoData metadata on {}", raster)
    return raster


def create_raster_footprint(
    input_raster: Path,
    output_vector: Path,
    *,
    vector_format: VectorFormat = "gpkg",
    layer_name: str = "raster_footprint",
    overwrite: bool = False,
) -> Path:
    """Create a valid-data footprint excluding source NoData pixels."""
    input_raster = input_raster.absolute()
    output_vector = output_vector.absolute()
    _normalized_format, format_spec = resolve_vector_format(vector_format)
    driver_name = format_spec.driver
    driver = ogr.GetDriverByName(driver_name)
    if driver is None:
        msg = f"The GDAL {driver_name} driver is unavailable."
        raise RuntimeError(msg)
    if output_vector.exists():
        if not overwrite:
            msg = f"Output already exists: {output_vector}"
            raise FileExistsError(msg)
        driver.DeleteDataSource(str(output_vector))
    output_vector.parent.mkdir(parents=True, exist_ok=True)
    options = gdal.FootprintOptions(format=driver_name, layerName=layer_name, writeAbsolutePath=True)
    with gdal.ExceptionMgr():
        result = gdal.Footprint(str(output_vector), str(input_raster), options=options)
        if result is None:
            msg = f"GDAL could not create a footprint for {input_raster}"
            raise RuntimeError(msg)
        result = None
    logger.info(f"Created raster footprint: {output_vector}")
    return output_vector


def get_vector_extent(vector_path: Path) -> tuple[float, float, float, float]:
    """Return the combined ``(xmin, ymin, xmax, ymax)`` extent of all vector layers."""
    vector_path = vector_path.absolute()
    with gdal.ExceptionMgr():
        dataset = gdal.OpenEx(str(vector_path), gdal.OF_VECTOR)
        if dataset is None or dataset.GetLayerCount() < 1:
            msg = f"GDAL could not open vector layers from {vector_path}"
            raise RuntimeError(msg)
        extents = [dataset.GetLayerByIndex(index).GetExtent() for index in range(dataset.GetLayerCount())]
        dataset = None
    return (
        min(extent[0] for extent in extents),
        min(extent[2] for extent in extents),
        max(extent[1] for extent in extents),
        max(extent[3] for extent in extents),
    )


def get_raster_extent(raster: Path) -> tuple[float, float, float, float]:
    """Return an axis-aligned extent calculated from all four raster corners."""
    raster = raster.absolute()
    with gdal.ExceptionMgr():
        dataset = gdal.Open(str(raster), gdal.GA_ReadOnly)
        if dataset is None:
            msg = f"GDAL could not open {raster}"
            raise RuntimeError(msg)
        transform = dataset.GetGeoTransform()
        corners = [
            gdal.ApplyGeoTransform(transform, pixel, line)
            for pixel, line in (
                (0, 0),
                (dataset.RasterXSize, 0),
                (0, dataset.RasterYSize),
                (dataset.RasterXSize, dataset.RasterYSize),
            )
        ]
        dataset = None
    return (
        min(point[0] for point in corners),
        min(point[1] for point in corners),
        max(point[0] for point in corners),
        max(point[1] for point in corners),
    )


def polygonize_flood_extent(
    input_raster: Path,
    output_vector: Path,
    *,
    vector_format: VectorFormat = "gpkg",
    overwrite: bool = False,
) -> Path:
    """Polygonize flooded cells from a Byte mask into a vector dataset.

    The raster mask band excludes the NoData value 0, so only flooded cells
    become polygons. The integer ``value`` field records the source cell value.
    GeoPackage is the default; other formats from the shared vector-format
    registry remain available for systems that require them.

    Args:
        input_raster: Flood mask created by :func:`calculate_flood_extent`.
        output_vector: Destination vector dataset path.
        vector_format: A format from the shared GDAL vector-format registry.
        overwrite: Permit deletion and recreation of an existing dataset.

    Returns:
        The absolute vector dataset path.
    """
    input_raster = input_raster.absolute()
    output_vector = output_vector.absolute()
    _normalized_format, format_spec = resolve_vector_format(vector_format)
    driver_name = format_spec.driver
    driver = ogr.GetDriverByName(driver_name)
    if driver is None:
        msg = f"The GDAL {driver_name} driver is unavailable."
        raise RuntimeError(msg)
    if output_vector.exists():
        if not overwrite:
            msg = f"Output already exists: {output_vector}"
            raise FileExistsError(msg)
        driver.DeleteDataSource(str(output_vector))

    output_vector.parent.mkdir(parents=True, exist_ok=True)
    logger.debug("Polygonizing flood extent {} to {}", input_raster, output_vector)
    with gdal.ExceptionMgr():
        source = gdal.Open(str(input_raster), gdal.GA_ReadOnly)
        if source is None:
            msg = f"GDAL could not open {input_raster}"
            raise RuntimeError(msg)
        band = source.GetRasterBand(1)
        destination = driver.CreateDataSource(str(output_vector))
        if destination is None:
            msg = f"GDAL could not create {output_vector}"
            raise RuntimeError(msg)
        layer = destination.CreateLayer(output_vector.stem, srs=source.GetSpatialRef(), geom_type=ogr.wkbPolygon)
        field = ogr.FieldDefn("value", ogr.OFTInteger)
        if layer.CreateField(field) != ogr.OGRERR_NONE:
            msg = f"GDAL could not create the value field in {output_vector}"
            raise RuntimeError(msg)
        result = gdal.Polygonize(band, band.GetMaskBand(), layer, 0, [], callback=None)
        destination = None
        source = None
        if result != gdal.CE_None:
            msg = f"GDAL failed to polygonize {input_raster} (error {result})"
            raise RuntimeError(msg)
    logger.info(f"Created flood extent polygons: {output_vector}")
    return output_vector


def _external_overviews_are_current(raster: Path, overview: Path, expected_count: int) -> bool:
    """Return whether a sidecar is newer than its raster and exposes enough levels."""
    if not overview.is_file() or overview.stat().st_mtime < raster.stat().st_mtime:
        return False
    with gdal.ExceptionMgr():
        dataset = gdal.Open(str(raster), gdal.GA_ReadOnly)
        if dataset is None or dataset.RasterCount < 1:
            return False
        count = dataset.GetRasterBand(1).GetOverviewCount()
        dataset = None
    return count >= expected_count


def _verify_raster(path: Path) -> None:
    """Raise when GDAL cannot reopen a raster with at least one non-empty band."""
    dataset = gdal.Open(str(path), gdal.GA_ReadOnly)
    if dataset is None or dataset.RasterCount < 1 or dataset.RasterXSize < 1 or dataset.RasterYSize < 1:
        msg = f"GDAL created an unreadable or empty raster: {path}"
        raise RuntimeError(msg)
    dataset = None
