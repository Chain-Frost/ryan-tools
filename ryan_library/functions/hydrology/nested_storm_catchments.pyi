import re as re
from collections.abc import Sequence as Sequence
from dataclasses import dataclass as dataclass
from math import isfinite as isfinite
from pathlib import Path as Path
from typing import Any as Any

import fiona as fiona
import numpy as _np  # noqa: ICN001 - private binding for explicit re-export
from numpy.typing import NDArray as NDArray
from pyproj import CRS as CRS
from pyproj import Transformer as Transformer
from ryan_hydrology.functions.hydrology.nested_storm_catchments import TOKEN as TOKEN
from ryan_hydrology.functions.hydrology.nested_storm_catchments import Catchment as Catchment
from ryan_hydrology.functions.hydrology.nested_storm_catchments import CatchmentInput as CatchmentInput
from ryan_hydrology.functions.hydrology.nested_storm_catchments import discover_catchments as discover_catchments
from ryan_hydrology.functions.hydrology.nested_storm_catchments import read_catchments as read_catchments
from ryan_hydrology.functions.hydrology.nested_storm_catchments import write_inventory_gpkg as write_inventory_gpkg
from ryan_hydrology.functions.hydrology.spatial_ifd import SUPPORTED_GRID_CRS as SUPPORTED_GRID_CRS
from shapely import transform as transform
from shapely.geometry import MultiPolygon as MultiPolygon
from shapely.geometry import Polygon as Polygon
from shapely.geometry import mapping as mapping
from shapely.geometry import shape as shape
from shapely.ops import unary_union as unary_union

np = _np
