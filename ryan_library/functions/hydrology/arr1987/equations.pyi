from pathlib import Path as Path

from ryan_hydrology.functions.hydrology.arr1987.catalogue import ARIS as ARIS
from ryan_hydrology.functions.hydrology.arr1987.catalogue import METHODS as METHODS
from ryan_hydrology.functions.hydrology.arr1987.catalogue import SOURCE as SOURCE
from ryan_hydrology.functions.hydrology.arr1987.equations import C_JARRAH as C_JARRAH
from ryan_hydrology.functions.hydrology.arr1987.equations import C_KIMBERLEY as C_KIMBERLEY
from ryan_hydrology.functions.hydrology.arr1987.equations import JARRAH as JARRAH
from ryan_hydrology.functions.hydrology.arr1987.equations import KIMBERLEY as KIMBERLEY
from ryan_hydrology.functions.hydrology.arr1987.equations import PILBARA as PILBARA
from ryan_hydrology.functions.hydrology.arr1987.equations import equation_sources as equation_sources
from ryan_hydrology.functions.hydrology.arr1987.equations import index_flood as index_flood
from ryan_hydrology.functions.hydrology.arr1987.equations import rational as rational
from ryan_hydrology.functions.hydrology.arr1987.rainfall import comparison_inputs as comparison_inputs
from ryan_hydrology.functions.hydrology.arr1987.rainfall import rainfall_requests as rainfall_requests
from ryan_hydrology.functions.hydrology.arr1987.screening import Record as Record
from ryan_hydrology.functions.hydrology.arr1987.screening import Review as Review
from ryan_hydrology.functions.hydrology.rainfall_inputs import Location as Location
from ryan_hydrology.functions.hydrology.rainfall_inputs.legacy_arr87 import (
    ARR87ContinuousResult as ARR87ContinuousResult,
)
from ryan_hydrology.functions.hydrology.rainfall_inputs.legacy_arr87 import (
    qualify_arr87_continuous_curves as qualify_arr87_continuous_curves,
)
from ryan_hydrology.functions.hydrology.regional_comparison import Comparison as Comparison
from ryan_hydrology.functions.hydrology.regional_comparison import Factor as Factor
from ryan_hydrology.functions.hydrology.regional_comparison import Interpolation as Interpolation
from ryan_hydrology.functions.hydrology.regional_comparison import fringe_warning as fringe_warning
from ryan_hydrology.functions.hydrology.regional_comparison import interpolate as interpolate
