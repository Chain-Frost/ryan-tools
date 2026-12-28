import hashlib as hashlib
import os as os
import shutil as shutil
from dataclasses import dataclass as dataclass
from pathlib import Path as Path
from typing import Literal as Literal
from typing import cast as cast

import numpy as _np  # noqa: ICN001 - private binding for explicit re-export
import rasterio as rasterio
from rasterio.enums import MaskFlags as MaskFlags
from rasterio.windows import Window as Window
from ryan_core.functions import file_verification as file_verification
from ryan_core.functions.file_verification import FileSnapshot as FileSnapshot
from ryan_core.functions.file_verification import hash_file as hash_file
from ryan_spatial.functions.gdal.raster_recompression import CompressionName as CompressionName
from ryan_spatial.functions.gdal.raster_recompression import RasterInspection as RasterInspection
from ryan_spatial.functions.gdal.raster_recompression import RasterSignature as RasterSignature
from ryan_spatial.functions.gdal.raster_recompression import StreamCopyEvidence as StreamCopyEvidence
from ryan_spatial.functions.gdal.raster_recompression import WindowDigest as WindowDigest
from ryan_spatial.functions.gdal.raster_recompression import capture_raster_signature as capture_raster_signature
from ryan_spatial.functions.gdal.raster_recompression import compare_raster_metadata as compare_raster_metadata
from ryan_spatial.functions.gdal.raster_recompression import copy_file_with_digest as copy_file_with_digest
from ryan_spatial.functions.gdal.raster_recompression import inspect_geotiff as inspect_geotiff
from ryan_spatial.functions.gdal.raster_recompression import (
    raster_has_external_dependencies as raster_has_external_dependencies,
)
from ryan_spatial.functions.gdal.raster_recompression import snapshot_file as snapshot_file
from ryan_spatial.functions.gdal.raster_recompression import snapshot_is_unchanged as snapshot_is_unchanged
from ryan_spatial.functions.gdal.raster_recompression import (
    stage_raster_with_dependencies as stage_raster_with_dependencies,
)
from ryan_spatial.functions.gdal.raster_recompression import stream_copy_eligibility as stream_copy_eligibility
from ryan_spatial.functions.gdal.raster_recompression import stream_copy_float32_geotiff as stream_copy_float32_geotiff
from ryan_spatial.functions.gdal.raster_recompression import verify_rasters_exact as verify_rasters_exact
from ryan_spatial.functions.gdal.raster_recompression import verify_stream_copy_output as verify_stream_copy_output
from typing_extensions import Buffer as Buffer

np = _np
