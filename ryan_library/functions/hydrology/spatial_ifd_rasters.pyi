import json as json
from collections.abc import Callable as Callable
from contextlib import closing as closing
from dataclasses import dataclass as dataclass
from decimal import Decimal as Decimal
from math import isfinite as isfinite
from pathlib import Path as Path
from tempfile import TemporaryDirectory as TemporaryDirectory
from typing import Protocol as Protocol
from typing import cast as cast

import numpy as _np  # noqa: ICN001 - private binding for explicit re-export
import numpy.typing as _npt  # noqa: ICN001 - private binding for explicit re-export
import rasterio as rasterio
from ryan_hydrology.functions.hydrology.spatial_ifd import ARR_ENDPOINT as ARR_ENDPOINT
from ryan_hydrology.functions.hydrology.spatial_ifd import SUPPORTED_GRID_CRS as SUPPORTED_GRID_CRS
from ryan_hydrology.functions.hydrology.spatial_ifd import WGS84 as WGS84
from ryan_hydrology.functions.hydrology.spatial_ifd import GridSpec as GridSpec
from ryan_hydrology.functions.hydrology.spatial_ifd import SpatialIFDGrid as SpatialIFDGrid
from ryan_hydrology.functions.hydrology.spatial_ifd_rasters import Comparison as Comparison
from ryan_hydrology.functions.hydrology.spatial_ifd_rasters import ReferenceGrid as ReferenceGrid
from ryan_hydrology.functions.hydrology.spatial_ifd_rasters import compare_reference as compare_reference
from ryan_hydrology.functions.hydrology.spatial_ifd_rasters import read_reference_raster as read_reference_raster
from ryan_hydrology.functions.hydrology.spatial_ifd_rasters import weighted_depth as weighted_depth
from ryan_hydrology.functions.hydrology.spatial_ifd_rasters import write_geotiff as write_geotiff

np = _np
npt = _npt
