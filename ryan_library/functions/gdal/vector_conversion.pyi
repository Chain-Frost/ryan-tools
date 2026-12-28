import shutil as shutil
import tempfile as tempfile
from pathlib import Path as Path
from typing import Any as Any
from typing import Literal as Literal
from typing import NamedTuple as NamedTuple

from osgeo import gdal as gdal  # pyright: ignore[reportMissingTypeStubs]  # Native GDAL bindings
from ryan_spatial.functions.gdal.vector_conversion import VECTOR_FORMATS as VECTOR_FORMATS
from ryan_spatial.functions.gdal.vector_conversion import VectorFormat as VectorFormat
from ryan_spatial.functions.gdal.vector_conversion import VectorFormatSpec as VectorFormatSpec
from ryan_spatial.functions.gdal.vector_conversion import VectorOutputExistsError as VectorOutputExistsError
from ryan_spatial.functions.gdal.vector_conversion import get_unique_attribute_values as get_unique_attribute_values
from ryan_spatial.functions.gdal.vector_conversion import get_vector_layer_names as get_vector_layer_names
from ryan_spatial.functions.gdal.vector_conversion import require_vector_driver as require_vector_driver
from ryan_spatial.functions.gdal.vector_conversion import resolve_vector_format as resolve_vector_format
from ryan_spatial.functions.gdal.vector_conversion import translate_vector_dataset as translate_vector_dataset
