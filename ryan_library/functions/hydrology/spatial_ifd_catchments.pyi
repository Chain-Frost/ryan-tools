from dataclasses import dataclass as dataclass
from math import fsum as fsum
from math import isclose as isclose
from math import isfinite as isfinite
from pathlib import Path as Path
from typing import cast as cast

import fiona as fiona
import numpy as _np  # noqa: ICN001 - private binding for explicit re-export
import numpy.typing as _npt  # noqa: ICN001 - private binding for explicit re-export
from pyproj import Geod as Geod
from rasterio.crs import CRS as CRS
from ryan_hydrology.functions.hydrology.spatial_ifd import GDA94 as GDA94
from ryan_hydrology.functions.hydrology.spatial_ifd import SUPPORTED_GRID_CRS as SUPPORTED_GRID_CRS
from ryan_hydrology.functions.hydrology.spatial_ifd import GridSpec as GridSpec
from ryan_hydrology.functions.hydrology.spatial_ifd import SpatialIFDGrid as SpatialIFDGrid
from ryan_hydrology.functions.hydrology.spatial_ifd_catchments import CatchmentWeights as CatchmentWeights
from ryan_hydrology.functions.hydrology.spatial_ifd_catchments import catchment_weights as catchment_weights
from ryan_hydrology.functions.hydrology.spatial_ifd_catchments import read_catchment_polygon as read_catchment_polygon
from ryan_hydrology.functions.hydrology.spatial_ifd_rasters import weighted_depth as weighted_depth
from shapely.geometry import GeometryCollection as GeometryCollection
from shapely.geometry import MultiPolygon as MultiPolygon
from shapely.geometry import Polygon as Polygon
from shapely.geometry import box as box
from shapely.geometry import shape as shape
from shapely.geometry.base import BaseGeometry as BaseGeometry
from shapely.geometry.polygon import orient as orient
from shapely.ops import unary_union as unary_union

np = _np
npt = _npt
