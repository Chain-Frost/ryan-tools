from math import ceil as ceil
from math import isfinite as isfinite
from pathlib import Path as Path
from typing import Literal as Literal
from typing import TypeAlias as TypeAlias

import numpy as _np  # noqa: ICN001 - private binding for explicit re-export
import rasterio as rasterio
from loguru import logger as logger
from numpy.typing import NDArray as NDArray
from rasterio.errors import WindowError as WindowError
from ryan_spatial.functions.gdal.profiling import BoolArray as BoolArray
from ryan_spatial.functions.gdal.profiling import FloatArray as FloatArray
from ryan_spatial.functions.gdal.profiling import RasterSamplingError as RasterSamplingError
from ryan_spatial.functions.gdal.profiling import SamplingMethod as SamplingMethod
from ryan_spatial.functions.gdal.profiling import interpolate_short_nan_gaps as interpolate_short_nan_gaps
from ryan_spatial.functions.gdal.profiling import sample_raster_along_line as sample_raster_along_line
from shapely.geometry import LineString as LineString

np = _np
