"""Validate raster grid metadata without reading cell values."""

# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false, reportUnknownVariableType=false

import math
from collections.abc import Sequence
from pathlib import Path
from typing import cast

from osgeo import gdal, osr


def validate_same_grid(input_files: Sequence[Path]) -> None:
    """Require rasters to share a north-up pixel grid and coordinate reference system.

    Transforms must have positive X and negative Y pixel sizes and no rotation
    or shear. Origin offsets must be whole pixels within an absolute tolerance
    of 1e-8 pixel. Differences in pixel size must stay within that tolerance
    even when accumulated across the full width or height of a tile. Rasters
    with no CRS may share a local grid with other untagged rasters.

    Raises:
        ValueError: If an input has incompatible grid metadata.
        RuntimeError: If GDAL cannot open an input.
    """
    tolerance = 1e-8
    reference_transform: tuple[float, float, float, float, float, float] | None = None
    reference_crs: osr.SpatialReference | None = None
    with gdal.ExceptionMgr():
        for path in input_files:
            dataset = gdal.Open(str(path.absolute()))
            if dataset is None:
                msg = f"GDAL could not open {path}"
                raise RuntimeError(msg)
            transform = cast(
                "tuple[float, float, float, float, float, float] | None",
                dataset.GetGeoTransform(can_return_null=True),
            )
            crs: osr.SpatialReference | None = dataset.GetSpatialRef()
            width: int = dataset.RasterXSize
            height: int = dataset.RasterYSize
            dataset = None

            if transform is None or not all(map(math.isfinite, transform)):
                msg = f"Raster {path} needs a finite affine transform for a same-grid mosaic."
                raise ValueError(msg)
            origin_x, pixel_x, shear_x, origin_y, shear_y, pixel_y = transform
            if shear_x != 0 or shear_y != 0 or pixel_x <= 0 or pixel_y >= 0:
                msg = f"Raster {path} must have north-up pixels without rotation or shear for a same-grid mosaic."
                raise ValueError(msg)

            if reference_transform is None:
                reference_transform = transform
                reference_crs = crs
                continue

            reference = input_files[0]
            if (crs is None) != (reference_crs is None) or (
                crs is not None and reference_crs is not None and not crs.IsSame(reference_crs)
            ):
                msg = f"Raster {path} has a different coordinate reference system from {reference}."
                raise ValueError(msg)

            reference_x, reference_pixel_x, _, reference_y, _, reference_pixel_y = reference_transform
            if (
                abs((pixel_x - reference_pixel_x) / reference_pixel_x) * width > tolerance
                or abs((pixel_y - reference_pixel_y) / reference_pixel_y) * height > tolerance
            ):
                msg = f"Raster {path} has a different pixel size from {reference}."
                raise ValueError(msg)

            column_offset = (origin_x - reference_x) / reference_pixel_x
            row_offset = (origin_y - reference_y) / reference_pixel_y
            for axis, offset in (("column", column_offset), ("row", row_offset)):
                if not math.isfinite(offset) or abs(offset - round(offset)) > tolerance:
                    msg = (
                        f"Raster {path} has a fractional grid offset from {reference} ({axis} offset: {offset} pixels)."
                    )
                    raise ValueError(msg)
