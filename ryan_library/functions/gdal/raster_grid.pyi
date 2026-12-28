import math as math
from collections.abc import Sequence as Sequence
from pathlib import Path as Path
from typing import cast as cast

from osgeo import gdal as gdal  # pyright: ignore[reportMissingTypeStubs]  # Native GDAL bindings
from osgeo import osr as osr  # pyright: ignore[reportMissingTypeStubs]  # Native GDAL bindings
from ryan_spatial.functions.gdal.raster_grid import validate_same_grid as validate_same_grid
