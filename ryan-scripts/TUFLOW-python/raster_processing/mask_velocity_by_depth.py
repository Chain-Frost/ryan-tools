#!/usr/bin/env python
"""Create a velocity display raster without editing the TUFLOW results.

Run python mask_velocity_by_depth.py DIRECTORY --depth-threshold 0.05
or edit the settings below. Optionally set --velocity-threshold in m/s.
Style band 1 of *_V_Max_display.tif with zero transparent. Band 2 explains
the display values. Both bands reserve NoData for missing coverage.
"""

# pyright: reportMissingTypeStubs=false, reportUnknownArgumentType=false
# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownParameterType=false

from __future__ import annotations

import argparse
import math
import os
from collections.abc import Sequence
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import rasterio
import rasterio.io
from loguru import logger
from rasterio.enums import Resampling
from rasterio.warp import reproject

from ryan_library.functions.gdal.raster_processing import read_masked_raster_band
from ryan_library.functions.loguru_helpers import setup_logger

__version__ = "2026-12-21.1"
TARGET_DIRECTORIES: Sequence[Path] = ()
DEPTH_THRESHOLD = 0.05  # metres
VELOCITY_THRESHOLD = 0.0  # m/s, zero leaves speed filtering to the map style
OVERWRITE = False  # only replace a recognised display output
LOG_LEVEL = "INFO"
LOG_FILE: Path | None = None


def derive_depth_path(velocity_path: Path) -> Path:
    prefix = velocity_path.stem[: -len("_V_Max")]
    return velocity_path.with_name(f"{prefix}_d_HR_Max{velocity_path.suffix}")


def _read_values(dataset: rasterio.io.DatasetReader) -> np.ndarray:
    """Apply independent validity and numeric NoData together, including external masks."""
    dtype = np.float32 if dataset.dtypes[0] == "float32" else np.float64
    source = read_masked_raster_band(dataset.name)
    values = np.array(source.data, dtype=dtype, copy=True)
    values[np.ma.getmaskarray(source)] = np.nan
    if dataset.nodata is not None:
        values[values == dataset.nodata] = np.nan
    values[~np.isfinite(values)] = np.nan
    return values


def _depth_classes(depth_path: Path, velocity: rasterio.io.DatasetReader, threshold: float) -> np.ndarray:
    """Keep the maximum-depth rule across covered fine cells, including valid shallow zeros."""
    with rasterio.open(depth_path) as depth:
        values = _read_values(depth)
        fine = np.where(np.isnan(values), 0, np.where(values >= threshold, 2, 1)).astype(np.uint8)
        aligned = np.zeros(velocity.shape, dtype=np.uint8)
        reproject(
            source=fine,
            destination=aligned,
            src_transform=depth.transform,
            src_crs=depth.crs,
            dst_transform=velocity.transform,
            dst_crs=velocity.crs,
            resampling=Resampling.max,
            src_nodata=0,
            dst_nodata=0,
        )
    return aligned


def _check_destination(output: Path, *, overwrite: bool) -> None:
    """Prevent replacing other data or inheriting stale external masks and overviews."""
    for suffix in (".msk", ".aux.xml", ".ovr", ".msk.ovr"):
        sibling = output.with_name(output.name + suffix)
        if sibling.exists() or sibling.is_symlink():
            raise FileExistsError(sibling)
    if output.is_symlink():
        raise FileExistsError(output)
    if output.exists():
        if not overwrite:
            raise FileExistsError(output)
        with rasterio.open(output) as old:
            if old.tags().get("velocity_display") != "1" or len(old.files) != 1:
                raise FileExistsError(output)


def process_velocity_file(
    velocity_path: Path,
    depth_path: Path,
    threshold: float,
    aep_label: str,
    *,
    velocity_threshold: float = VELOCITY_THRESHOLD,
    overwrite: bool = OVERWRITE,
) -> bool:
    """Classify a single pair. Preserve both sources and any previous output on failure."""
    output = velocity_path.with_name(f"{velocity_path.stem}_display.tif")
    try:
        if any(not math.isfinite(x) or x < 0 for x in (threshold, velocity_threshold)):
            msg = "Depth and velocity thresholds must be finite and non-negative."
            raise ValueError(msg)
        legacy = velocity_path.with_name(f"{velocity_path.stem}_original.tif")
        if legacy.exists():
            msg = f"Legacy backup present: {legacy}. Supply the verified original grid and sidecars in a fresh folder."
            raise ValueError(msg)
        _check_destination(output, overwrite=overwrite)
        with rasterio.open(velocity_path) as velocity:
            depth_class = _depth_classes(depth_path, velocity, threshold)
            speed = _read_values(velocity)
            valid = (depth_class != 0) & np.isfinite(speed)
            retained = (depth_class == 2) & (speed >= velocity_threshold)
            reason = np.where(valid, np.where(depth_class == 1, 2, np.where(retained, 1, 3)), np.nan)
            speed[~retained] = 0.0
            speed[~valid] = np.nan
            profile = velocity.meta.copy()
            profile.update(
                driver="GTiff",
                count=2,
                dtype=speed.dtype.name,
                nodata=np.nan,
                compress="deflate",
                BIGTIFF="IF_SAFER",
            )
        with TemporaryDirectory(dir=output.parent) as folder:
            staged = Path(folder) / output.name
            with rasterio.open(staged, "w", **profile) as dst:
                dst.write(speed, 1)
                dst.write(reason, 2)
                dst.set_band_description(1, "Display velocity (m/s)")
                dst.set_band_description(2, "1 retained, 2 shallow, 3 low speed")
                dst.update_tags(
                    velocity_display="1",
                    depth_threshold_m=threshold,
                    velocity_threshold_m_s=velocity_threshold,
                    velocity_source=velocity_path.name,
                    depth_source=depth_path.name,
                )
            _check_destination(output, overwrite=overwrite)
            if overwrite and output.exists():
                staged.replace(output)
            elif os.name == "nt":
                # Windows rename refuses existing targets, even on shares without hard links.
                staged.rename(output)
            else:
                output.hardlink_to(staged)
        logger.success("[{}] Wrote {} with {} covered cells.", aep_label, output, int(valid.sum()))
    except Exception:
        logger.exception("Failed to process {}", velocity_path)
        return False
    return True


def process_root(
    root: Path, threshold: float, *, velocity_threshold: float = VELOCITY_THRESHOLD, overwrite: bool = OVERWRITE
) -> bool:
    files = sorted(root.expanduser().absolute().glob("*_V_Max.[tT][iI][fF]"))
    if not files:
        logger.error("No *_V_Max.tif rasters in {}", root)
        return False
    results = [
        process_velocity_file(
            path,
            derive_depth_path(path),
            threshold,
            path.stem,
            velocity_threshold=velocity_threshold,
            overwrite=overwrite,
        )
        for path in files
    ]
    return all(results)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directories", nargs="*", type=Path, default=TARGET_DIRECTORIES)
    parser.add_argument("--depth-threshold", type=float, default=DEPTH_THRESHOLD, help="Minimum depth (m)")
    parser.add_argument("--velocity-threshold", type=float, default=VELOCITY_THRESHOLD, help="Minimum velocity (m/s)")
    parser.add_argument(
        "--overwrite",
        action=argparse.BooleanOptionalAction,
        default=OVERWRITE,
        help="Replace existing display products",
    )
    parser.add_argument("--version", action="version", version=__version__)
    args = parser.parse_args()
    if not args.directories:
        parser.error("Supply a directory or edit TARGET_DIRECTORIES.")
    with setup_logger(console_log_level=LOG_LEVEL.upper(), log_file=str(LOG_FILE) if LOG_FILE else None):
        results = [
            process_root(
                root, args.depth_threshold, velocity_threshold=args.velocity_threshold, overwrite=args.overwrite
            )
            for root in args.directories
        ]
    return 0 if all(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
