import math as math
import os as os
import re as re
from collections.abc import Sequence as Sequence
from dataclasses import dataclass as dataclass
from dataclasses import replace as replace
from pathlib import Path as Path
from typing import Any as Any
from typing import cast as cast

import fiona as fiona
import geopandas as _gpd
import numpy as _np  # noqa: ICN001 - private binding for explicit re-export
import rasterio as rasterio
from affine import Affine as Affine
from loguru import logger as logger
from rasterio.enums import Resampling as Resampling
from rasterio.features import geometry_mask as geometry_mask
from rasterio.features import shapes as shapes
from rasterio.transform import array_bounds as array_bounds
from rasterio.transform import from_origin as from_origin
from rasterio.windows import Window as Window
from rasterio.windows import from_bounds as from_bounds
from ryan_spatial.functions.gdal.raster_processing import RasterProfile as RasterProfile
from ryan_spatial.functions.gdal.raster_processing import geotiff_creation_options as geotiff_creation_options
from ryan_spatial.functions.gdal.terrain_crop import AnalysisBounds as AnalysisBounds
from ryan_spatial.functions.gdal.terrain_crop import PlannedLayer as PlannedLayer
from ryan_spatial.functions.gdal.terrain_crop import PlanningGrid as PlanningGrid
from ryan_spatial.functions.gdal.terrain_crop import TerrainLayer as TerrainLayer
from ryan_spatial.functions.gdal.terrain_crop import allocate_retained_coverage as allocate_retained_coverage
from ryan_spatial.functions.gdal.terrain_crop import build_plan as build_plan
from ryan_spatial.functions.gdal.terrain_crop import write_coverage_qa as write_coverage_qa
from ryan_spatial.functions.gdal.terrain_crop import write_layer as write_layer
from shapely import box as _vector_box
from shapely import covers as _covers_geometry
from shapely import union_all as union_all
from shapely.geometry import box as box
from shapely.geometry import mapping as mapping
from shapely.geometry import shape as shape

covers_geometry = _covers_geometry
gpd = _gpd
np = _np
vector_box = _vector_box
