# ryan_library/orchestrators/gdal/gdal_flood_extent.py
"""Discover rasters and generate flood extents from a selectable source band.

The default discovery pattern targets TUFLOW maximum-depth rasters. Callers may
instead provide any glob pattern, recurse through subdirectories, select a
different raster band, and remove small connected regions with GDAL's sieve
filter. Polygon output defaults to GeoPackage.
"""

import json
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from typing import Literal, cast

from loguru import logger

from ryan_library.functions.gdal.raster_processing import (
    GdalConcurrency,
    RasterProfile,
    VectorFormat,
    calculate_flood_extent,
    plan_gdal_concurrency,
    polygonize_flood_extent,
    sieve_raster,
)
from ryan_library.functions.loguru_helpers import setup_logger


def generate_flood_extents(
    paths_to_process: list[Path],
    console_log_level: str = "INFO",
    qgis_path: Path | None = None,
    *,
    cutoff_values: tuple[float, ...] = (0.0,),
    file_patterns: tuple[str, ...] = ("*_d_HR_Max.tif",),
    recursive: bool = False,
    input_band: int = 1,
    sieve_pixels: int | None = None,
    connectedness: Literal[4, 8] = 8,
    keep_intermediate_masks: bool = False,
    profile: RasterProfile = "tuflow",
    vector_format: VectorFormat = "gpkg",
    workers: int | None = None,
    overwrite: bool = False,
) -> list[Path]:
    """Generate raster and polygon flood extents for matching inputs.

    Args:
        paths_to_process: Directories searched for input rasters.
        console_log_level: Loguru console threshold used during the workflow.
        qgis_path: Deprecated compatibility argument; Python GDAL no longer
            requires a QGIS installation path.
        cutoff_values: Depth thresholds in source-raster units.
        file_patterns: Glob patterns used to discover source rasters.
        recursive: Search below each input directory when true.
        input_band: One-based source band used for classification.
        sieve_pixels: Optional minimum connected-region size in pixels.
        connectedness: Four- or eight-connected neighbourhood for sieving.
        keep_intermediate_masks: Retain unsieved masks beside their sources.
        profile: Storage profile used for flood-mask GeoTIFFs.
        vector_format: Polygon output format; ``gpkg`` (default) or ``shp``.
        workers: Optional upper limit for concurrent source rasters.
        overwrite: Permit replacement of unverified products or changed settings and force regeneration.

    Returns:
        Alternating raster and vector paths for every source/cutoff pair.
    """
    with setup_logger(console_log_level=console_log_level):
        if qgis_path is not None:
            logger.warning(f"Ignoring obsolete QGIS path because Python GDAL is installed: {qgis_path}")

        matched_files: list[Path] = sorted(
            {
                path.absolute()
                for root in paths_to_process
                for pattern in file_patterns
                for path in (root.absolute().rglob(pattern) if recursive else root.absolute().glob(pattern))
                if path.is_file() and "_FE_" not in path.stem
            }
        )
        if not matched_files:
            logger.warning(f"No files matching {file_patterns} found to process.")
            return []

        if len({path.with_suffix("") for path in matched_files}) != len(matched_files):
            msg = (
                "Inputs with the same directory and stem would write the same extent. Process them in separate folders."
            )
            raise ValueError(msg)

        concurrency: GdalConcurrency = plan_gdal_concurrency(len(matched_files), workers)
        logger.info(
            f"Processing {len(matched_files)} raster(s) with {concurrency.workers} worker(s) and "
            f"{concurrency.threads_per_dataset} GDAL thread(s) per raster."
        )

        def process(filepath: Path) -> list[Path]:
            return process_file(
                filepath,
                cutoff_values=cutoff_values,
                input_band=input_band,
                sieve_pixels=sieve_pixels,
                connectedness=connectedness,
                keep_intermediate_masks=keep_intermediate_masks,
                profile=profile,
                vector_format=vector_format,
                threads=concurrency.threads_per_dataset,
                overwrite=overwrite,
            )

        if concurrency.workers == 1:
            nested_outputs: list[list[Path]] = [process(filepath=path) for path in matched_files]
        else:
            with ThreadPoolExecutor(max_workers=concurrency.workers) as executor:
                nested_outputs = list(executor.map(process, matched_files))
        outputs: list[Path] = [output for group in nested_outputs for output in group]
        logger.info(f"Flood extent processing completed: {len(outputs)} output file(s).")
        return outputs


def _file_stamps(paths: list[Path]) -> dict[str, list[int]]:
    """Track file changes without reading large raster contents."""
    stamps: dict[str, list[int]] = {}
    for path in paths:
        try:
            stat = path.stat()
        except FileNotFoundError:
            continue
        stamps[path.name] = [stat.st_size, stat.st_mtime_ns]
    return stamps


def _source_stamps(source: Path) -> dict[str, list[int]]:
    paths = [source, source.with_name(source.name + ".msk"), source.with_name(source.name + ".aux.xml")]
    paths.extend(source.with_suffix(ext) for ext in (".hdr", ".prj", ".tfw", ".wld"))
    return _file_stamps(paths)


def _can_reuse(
    receipt: Path,
    settings: dict[str, object],
    inputs: dict[str, list[int]],
    products: list[Path],
) -> bool:
    """Refresh changed sources and missing products only for a known combination."""
    present = _file_stamps(products)
    if not present and not receipt.exists():
        return False
    try:
        record: object = json.loads(receipt.read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        record = None
    if isinstance(record, dict):
        fields = cast("dict[str, object]", record)
        recorded = fields.get("outputs")
        if fields.get("settings") == settings and isinstance(recorded, dict):
            stamps = cast("dict[str, object]", recorded)
            if all(stamps.get(name) == stamp for name, stamp in present.items()):
                return len(present) == len(products) and fields.get("inputs") == inputs
    msg = f"Unverified flood extent outputs or changed settings for {products[0]}. Use a fresh folder or --overwrite."
    raise FileExistsError(msg)


def _record_completion(
    receipt: Path,
    settings: dict[str, object],
    filepath: Path,
    inputs: dict[str, list[int]],
    products: list[Path],
) -> None:
    """Publish the receipt only after every requested product has been created."""
    if inputs != _source_stamps(filepath):
        msg = f"Source files changed while processing flood extent: {filepath}"
        raise RuntimeError(msg)
    completed = _file_stamps(products)
    if len(completed) != len(products):
        msg = f"Incomplete flood extent outputs for {filepath}"
        raise RuntimeError(msg)
    result = {"settings": settings, "inputs": inputs, "outputs": completed}
    with receipt.open("x", encoding="utf-8") as stream:
        json.dump(result, stream, indent=2)


def process_file(
    filepath: Path,
    *,
    cutoff_values: tuple[float, ...] = (0.0,),
    input_band: int = 1,
    sieve_pixels: int | None = None,
    connectedness: Literal[4, 8] = 8,
    keep_intermediate_masks: bool = False,
    profile: RasterProfile = "tuflow",
    vector_format: VectorFormat = "gpkg",
    threads: str = "ALL_CPUS",
    overwrite: bool = False,
) -> list[Path]:
    """Create flood-mask rasters and vector datasets beside one depth raster.

    Output names follow ``<input-stem>_FE_<cutoff>m``. When sieving is enabled,
    the classified mask is filtered before polygonization. Reuse requires
    matching settings and file stamps in a receipt from a completed run.
    Use overwrite to replace outputs with changed or unknown settings.
    """
    outputs: list[Path] = []
    if len({format_cutoff_value(value) for value in cutoff_values}) != len(set(cutoff_values)):
        msg = "Different cutoffs would produce the same flood extent filenames. Run them in separate folders."
        raise ValueError(msg)
    logger.info(f"Processing flood extents: {filepath}")
    for cutoff in cutoff_values:
        suffix: str = format_cutoff_value(cutoff)
        output_raster: Path = filepath.with_name(f"{filepath.stem}_FE_{suffix}m.tif")
        vector_extension: Literal[".gpkg"] | Literal[".shp"] = ".gpkg" if vector_format == "gpkg" else ".shp"
        output_vector: Path = filepath.with_name(f"{filepath.stem}_FE_{suffix}m{vector_extension}")
        receipt = output_raster.with_suffix(".settings.json")
        raw_mask = output_raster.with_name(f"{output_raster.stem}_mask.tif")
        products = [output_raster, output_vector]
        if vector_format == "shp":
            products.extend(output_vector.with_suffix(ext) for ext in (".shx", ".dbf"))
        retain_raw = sieve_pixels is not None and keep_intermediate_masks
        if retain_raw:
            products.append(raw_mask)
        settings: dict[str, object] = {
            "version": 1,
            "source": filepath.name,
            "cutoff": cutoff,
            "band": input_band,
            "sieve_pixels": sieve_pixels,
            "connectedness": connectedness if sieve_pixels is not None else None,
            "retain_raw": retain_raw,
            "profile": profile,
            "vector_format": vector_format,
        }
        inputs = _source_stamps(filepath)
        if not overwrite and _can_reuse(receipt, settings, inputs, products):
            logger.info(f"Flood extent outputs are current: {output_vector}")
        else:
            # Invalidate before any GDAL write. A failed rebuild must never authenticate a mixed pair.
            receipt.unlink(missing_ok=True)
            with ExitStack() as stack:
                calculation_output: Path = output_raster
                if sieve_pixels is not None:
                    if keep_intermediate_masks:
                        calculation_output = raw_mask
                    else:
                        temp_dir = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="ryan_fe_")))
                        calculation_output = temp_dir / output_raster.name
                calculate_flood_extent(
                    input_file=filepath,
                    output_raster=calculation_output,
                    cutoff=cutoff,
                    input_band=input_band,
                    profile=profile,
                    threads=threads,
                    overwrite=calculation_output.exists(),
                )
                if sieve_pixels is not None:
                    sieve_raster(
                        input_raster=calculation_output,
                        output_raster=output_raster,
                        threshold_pixels=sieve_pixels,
                        connectedness=connectedness,
                        profile=profile,
                        threads=threads,
                        overwrite=output_raster.exists(),
                    )
            polygonize_flood_extent(
                input_raster=output_raster,
                output_vector=output_vector,
                vector_format=vector_format,
                overwrite=output_vector.exists(),
            )
            _record_completion(receipt, settings, filepath, inputs, products)
        outputs.extend((output_raster, output_vector))
    return outputs


def format_cutoff_value(value: float) -> str:
    """Format a cutoff for filenames, e.g. ``0.05`` -> ``005``."""
    formatted: str = f"{value:g}"
    return formatted.replace("-", "neg").replace(".", "")


# Compatibility with previously copied flood extent wrappers.
main_processing = generate_flood_extents
