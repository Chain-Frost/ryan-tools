from collections.abc import Iterable as Iterable
from collections.abc import Iterator as Iterator
from collections.abc import Sequence as Sequence
from contextlib import closing as closing
from pathlib import Path as Path
from typing import Protocol as Protocol
from typing import cast as cast

import numpy as _np  # noqa: ICN001 - private binding for explicit re-export
import numpy.typing as _npt  # noqa: ICN001 - private binding for explicit re-export
import rasterio as rasterio
from loguru import logger as logger
from rasterio.enums import MaskFlags as MaskFlags
from ryan_core.functions.engineering_units import convert_value as convert_value
from ryan_spatial.functions._raster_values import valid_float64_values as valid_float64_values
from ryan_spatial.functions.gdal.physical_band import PhysicalBandMetadata as PhysicalBandMetadata
from ryan_spatial.functions.gdal.physical_band import validate_unscaled_band as validate_unscaled_band
from ryan_spatial.functions.gdal.stage_storage import compute_stage_storage as compute_stage_storage
from ryan_spatial.functions.gdal.stage_storage import find_elevation_bounds as find_elevation_bounds

np = _np
npt = _npt
