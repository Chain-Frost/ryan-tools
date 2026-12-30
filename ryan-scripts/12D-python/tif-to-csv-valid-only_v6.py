"""Convert valid cells from adjacent GeoTIFFs to XYZ CSV files for 12d.

Place input ``*.tif`` files beside this script, then review ``nodata_values``,
``tile_size``, and ``use_tiling`` in :func:`main`. Run
``python tif-to-csv-valid-only_v6.py``; outputs are written under
``output_csv_files`` beside the script.

With tiling disabled, each raster produces one CSV. With tiling enabled, the
output is split into coordinate-based tiles by the shared terrain processor.
"""

import logging
from pathlib import Path

import pandas as pd

from ryan_library.functions.terrain_processing import parallel_process_multiple_terrain


def save_tile_csv(tile_df: pd.DataFrame, output_dir: Path, base_filename: str, i: int, j: int) -> None:
    """Saves a tile DataFrame as a CSV file."""
    logger = logging.getLogger(__name__)
    tile_filename = f"{base_filename}_tile_{i}_{j}.csv"
    tile_path = output_dir / tile_filename

    try:
        # Save the tile DataFrame to CSV
        tile_df.to_csv(tile_path, index=False)
        logger.info("Saved tile: %s", tile_filename)
    except Exception:
        logger.exception("Failed to save CSV tile %s", tile_filename)


def save_full_csv(df: pd.DataFrame, output_dir: Path, base_filename: str) -> None:
    """Saves the full DataFrame as a single CSV file without tiling."""
    logger = logging.getLogger(__name__)
    csv_filename = f"{base_filename}.csv"
    output_path = output_dir / csv_filename

    try:
        # Save the full DataFrame to CSV
        df.to_csv(output_path, index=False)
        logger.info("Saved file without tiling: %s", csv_filename)
    except Exception:
        logger.exception("Failed to save CSV file %s", csv_filename)


def main() -> None:
    # Set up logging
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler("csv_processing.log", mode="w"),
        ],
    )
    logger = logging.getLogger(__name__)
    logger.info("Starting CSV terrain data processing script.")

    # Configuration parameters
    nodata_values = None  # Replace with your no data values or None
    tile_size = 1000  # Set your desired tile size here (e.g., in coordinate units)
    use_tiling = True  # Set to True to enable tiling

    # Set script_dir to a specific path
    script_dir = Path(__file__).absolute().parent
    logger.info("Script directory: %s", script_dir)

    # Verify that script_dir exists
    if not script_dir.exists():
        logger.error("The specified script directory does not exist: %s", script_dir)
        return

    # Define the output directory
    output_dir = script_dir / "output_csv_files"  # Using Path objects
    output_dir.mkdir(parents=True, exist_ok=True)
    logger.info("Output directory: %s", output_dir)

    # Find all .tif files in the script_dir
    tif_files = list(script_dir.glob("*.tif"))
    if not tif_files:
        logger.warning("No .tif files found in the script directory.")
        return
    logger.info("Found %d .tif files to process.", len(tif_files))

    # Define the saving function based on tiling
    if use_tiling:
        save_function = save_tile_csv
    else:
        save_function = save_full_csv

    # Start processing using the parallel_process_multiple_terrain function
    parallel_process_multiple_terrain(
        files=tif_files,
        output_dir=output_dir,
        nodata_values=nodata_values,
        tile_size=tile_size if use_tiling else None,
        save_function=save_function,
    )

    logger.info("Completed all terrain data processing.")


if __name__ == "__main__":
    main()
