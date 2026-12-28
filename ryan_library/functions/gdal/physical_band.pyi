from pathlib import Path as Path
from typing import Protocol as Protocol

import numpy as _np  # noqa: ICN001 - private binding for explicit re-export
from ryan_core.functions.engineering_units import Quantity as Quantity
from ryan_spatial.functions.gdal.physical_band import PhysicalBandMetadata as PhysicalBandMetadata
from ryan_spatial.functions.gdal.physical_band import validate_unscaled_band as validate_unscaled_band

np = _np
