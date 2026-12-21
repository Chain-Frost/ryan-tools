"""Thin the first GeoTIFF band into tiled XYZ CSV files for 12d import.

Run ``python thin-raster-terrain-for-12D_v5.py`` with Ryan Tools installed.
The script reads ``main-section-clip.tif`` beside this file and writes to
``thinned-data4``. Edit the paths in :func:`main` before use.

Tile sizes are in raster CRS units and are rounded down to whole cells in
each raster axis, with a minimum of one cell. Factor N selects every Nth row
and column from the raster origin. Output uses affine cell centres, keeps
finite elevations marked valid by Rasterio, and omits empty tiles. Filenames
identify the input stem, tile and sampling factor. Tiles are indexed from the
first column and first row. The factor is dimensionless. Nominal spacing is
the factor multiplied by each raster pixel dimension and is reported in the log.

Existing CSVs are protected. A failed run exits with an error and may leave
completed CSVs. Use a fresh output directory when retrying a failed run.
"""

import os
from collections.abc import Iterator
from itertools import islice
from math import isfinite
from multiprocessing import Pool
from pathlib import Path

import numpy as np
import pandas as pd
import rasterio
from affine import Affine
from loguru import logger
from rasterio.windows import Window

from ryan_library.functions.file_utils import ensure_output_directory
from ryan_library.functions.loguru_helpers import LogQueue, finish_worker_pool, setup_logger, worker_initializer
from ryan_library.functions.wrapper_utils import print_library_version


def assign_tiles(width: int, height: int, tile_width: int, tile_height: int) -> Iterator[tuple[int, int, Window]]:
    """Partition a raster into nonoverlapping integer windows."""
    for tile_col, col_off in enumerate(range(0, width, tile_width)):
        for tile_row, row_off in enumerate(range(0, height, tile_height)):
            yield (
                tile_col,
                tile_row,
                Window(
                    col_off=col_off,
                    row_off=row_off,
                    width=min(tile_width, width - col_off),
                    height=min(tile_height, height - row_off),
                ),
            )


def save_thinned_data(thinned_data: pd.DataFrame, output_path: Path, tile_id: str, factor: int) -> None:
    """Write one tile, retaining existing output and cleaning up a failed write."""
    output_file = output_path.open("x", encoding="utf-8", newline="")
    try:
        with output_file:
            thinned_data.to_csv(output_file, index=False)
    except Exception:
        output_path.unlink(missing_ok=True)
        raise
    logger.info("{}: Saved {} rows for factor {} to {}.", tile_id, len(thinned_data), factor, output_path)


def process_tile(
    window: Window,
    tile_id: str,
    input_file: str | Path,
    thinning_factors: list[int],
    output_dir: Path,
    transform: Affine,
) -> None:
    """Write nonempty XYZ samples selected by global raster indices."""
    logger.info("Processing {} from {}.", tile_id, input_file)
    with rasterio.open(input_file) as src:
        data = src.read(1, window=window)
        # Read the GDAL validity band separately to preserve integer elevations.
        mask = src.read_masks(1, window=window)

    row_off = int(window.row_off)
    col_off = int(window.col_off)
    for factor in thinning_factors:
        # The first local index is the next global multiple of the factor.
        row_start = (-row_off) % factor
        col_start = (-col_off) % factor
        elevations = data[row_start::factor, col_start::factor]
        valid = (mask[row_start::factor, col_start::factor] != 0) & np.isfinite(elevations)
        rows, cols = np.nonzero(valid)
        if rows.size == 0:
            logger.info("{}: No valid samples for factor {}.", tile_id, factor)
            continue

        row_centres = row_off + row_start + rows * factor + 0.5
        col_centres = col_off + col_start + cols * factor + 0.5
        x = transform.a * col_centres + transform.b * row_centres + transform.c
        y = transform.d * col_centres + transform.e * row_centres + transform.f
        samples = pd.DataFrame({"X": x, "Y": y, "Z": elevations[valid]})
        output_path = output_dir / f"{Path(input_file).stem}_{tile_id}_GRID_DTM_thinned_factor_{factor}.csv"
        save_thinned_data(samples, output_path, tile_id, factor)


def process_terrain_data(
    input_file: str | Path,
    output_dir: Path,
    thinning_factors: list[int] | None = None,
    tile_size: float = 5000,
    log_queue: LogQueue | None = None,
) -> None:
    """Export tiled samples, propagating any raster or CSV failures to the caller."""
    factors = [10, 5, 2] if thinning_factors is None else thinning_factors
    if not factors or any(type(factor) is not int or factor < 1 for factor in factors):
        msg = "Thinning factors must be positive integers."
        raise ValueError(msg)
    factors = list(dict.fromkeys(factors))

    if not isfinite(tile_size) or tile_size <= 0:
        message = "Tile size must be finite and positive."
        raise ValueError(message)
    with rasterio.open(input_file) as src:
        transform = src.transform
        resolution = src.res
        width, height = src.width, src.height
        logger.info("Processing {}. Raster CRS: {}.", input_file, src.crs)

    if not all(isfinite(size) and size > 0 for size in resolution):
        message = "Raster pixel dimensions must be finite and positive."
        raise ValueError(message)
    col_size, row_size = resolution
    # Cap each tile dimension at the raster dimension before dividing.
    tile_width = width if tile_size >= width * col_size else max(1, int(tile_size / col_size))
    tile_height = height if tile_size >= height * row_size else max(1, int(tile_size / row_size))
    tile_count = ((width - 1) // tile_width + 1) * ((height - 1) // tile_height + 1)
    logger.info("Processing {} tiles.", tile_count)

    for factor in factors:
        logger.info(
            "Factor {} nominal spacing in raster CRS units: {} along columns and {} along rows.",
            factor,
            factor * resolution[0],
            factor * resolution[1],
        )

    tasks = (
        (window, f"Tile_{col}_{row}", input_file, factors, output_dir, transform)
        for col, row, window in assign_tiles(width, height, tile_width, tile_height)
    )
    processes = min(os.cpu_count() or 1, tile_count)
    if processes == 1:
        for task in tasks:
            process_tile(*task)
    else:
        initializer = worker_initializer if log_queue is not None else None
        initargs = (log_queue,) if log_queue is not None else ()
        with Pool(processes=processes, initializer=initializer, initargs=initargs) as pool:
            # Bound queued windows. starmap lets workers finish the current
            # batch before propagating an error, allowing CSV cleanup to run.
            while batch := list(islice(tasks, 8 * processes)):
                pool.starmap(process_tile, batch)
            finish_worker_pool(pool, log_queue)
    logger.info("All processing complete for {}.", input_file)


def main() -> int:
    """Run the configured export and return a nonzero exit status on failure."""
    script_dir = Path(__file__).absolute().parent
    output_dir = script_dir / "thinned-data4"
    tif_files = list(script_dir.glob("main-section-clip.tif"))
    with setup_logger(console_log_level="INFO") as log_queue:
        try:
            if not tif_files:
                msg = f"No main-section-clip.tif found in {script_dir}"
                raise FileNotFoundError(msg)
            ensure_output_directory(output_dir)
            for file in tif_files:
                process_terrain_data(file, output_dir, log_queue=log_queue)
        except Exception as error:
            logger.error("Terrain export failed: {}", error)
            return 1
    print_library_version()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
