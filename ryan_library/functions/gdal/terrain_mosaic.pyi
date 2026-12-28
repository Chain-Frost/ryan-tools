import math as math
from collections.abc import Sequence as Sequence
from contextlib import ExitStack as ExitStack
from dataclasses import dataclass as dataclass
from pathlib import Path as Path
from typing import Any as Any
from typing import TypedDict as TypedDict
from typing import cast as cast

import fiona as fiona
import numpy as _np  # noqa: ICN001 - private binding for explicit re-export
import pyproj as pyproj
import rasterio as rasterio
from affine import Affine as Affine
from rasterio.crs import CRS as CRS
from rasterio.enums import Resampling as Resampling
from rasterio.features import rasterize as rasterize
from rasterio.transform import from_origin as from_origin
from rasterio.vrt import WarpedVRT as WarpedVRT
from rasterio.warp import transform_bounds as transform_bounds
from rasterio.warp import transform_geom as transform_geom
from rasterio.windows import Window as Window
from ryan_spatial.functions.gdal.terrain_mosaic import RasterProfile as RasterProfile
from ryan_spatial.functions.gdal.terrain_mosaic import TerrainLayer as TerrainLayer
from ryan_spatial.functions.gdal.terrain_mosaic import TerrainMosaic as TerrainMosaic
from ryan_spatial.functions.gdal.terrain_mosaic import compose_terrain as compose_terrain
from ryan_spatial.functions.gdal.terrain_mosaic import compose_terrain_layers as compose_terrain_layers
from ryan_spatial.functions.gdal.terrain_mosaic import require_horizontal_crs as require_horizontal_crs

np = _np
