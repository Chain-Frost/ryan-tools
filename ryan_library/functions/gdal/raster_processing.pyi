import os as os
from collections.abc import Sequence as Sequence
from dataclasses import dataclass as dataclass
from pathlib import Path as Path
from typing import Any as Any
from typing import Literal as Literal

import numpy as _np  # noqa: ICN001 - private binding for explicit re-export
from loguru import logger as logger
from osgeo import gdal as gdal  # pyright: ignore[reportMissingTypeStubs]  # Native GDAL bindings
from osgeo import ogr as ogr  # pyright: ignore[reportMissingTypeStubs]  # Native GDAL bindings
from ryan_spatial.functions.gdal.raster_processing import DEFAULT_OVERVIEW_LEVELS as DEFAULT_OVERVIEW_LEVELS
from ryan_spatial.functions.gdal.raster_processing import GdalConcurrency as GdalConcurrency
from ryan_spatial.functions.gdal.raster_processing import OverviewResampling as OverviewResampling
from ryan_spatial.functions.gdal.raster_processing import RasterProfile as RasterProfile
from ryan_spatial.functions.gdal.raster_processing import build_external_overviews as build_external_overviews
from ryan_spatial.functions.gdal.raster_processing import build_vrt as build_vrt
from ryan_spatial.functions.gdal.raster_processing import calculate_flood_extent as calculate_flood_extent
from ryan_spatial.functions.gdal.raster_processing import clear_raster_nodata as clear_raster_nodata
from ryan_spatial.functions.gdal.raster_processing import create_raster_footprint as create_raster_footprint
from ryan_spatial.functions.gdal.raster_processing import geotiff_creation_options as geotiff_creation_options
from ryan_spatial.functions.gdal.raster_processing import get_raster_extent as get_raster_extent
from ryan_spatial.functions.gdal.raster_processing import get_vector_extent as get_vector_extent
from ryan_spatial.functions.gdal.raster_processing import plan_gdal_concurrency as plan_gdal_concurrency
from ryan_spatial.functions.gdal.raster_processing import polygonize_flood_extent as polygonize_flood_extent
from ryan_spatial.functions.gdal.raster_processing import read_masked_raster_band as read_masked_raster_band
from ryan_spatial.functions.gdal.raster_processing import read_raster_band as read_raster_band
from ryan_spatial.functions.gdal.raster_processing import set_raster_nodata as set_raster_nodata
from ryan_spatial.functions.gdal.raster_processing import sieve_raster as sieve_raster
from ryan_spatial.functions.gdal.raster_processing import translate_to_geotiff as translate_to_geotiff
from ryan_spatial.functions.gdal.vector_conversion import VectorFormat as VectorFormat
from ryan_spatial.functions.gdal.vector_conversion import resolve_vector_format as resolve_vector_format

np = _np
