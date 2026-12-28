from math import isfinite as isfinite
from typing import Literal as Literal

from ryan_hydrology.functions.hydrology import kimberley_screening as _k
from ryan_hydrology.functions.hydrology import leinster_screening as _g
from ryan_hydrology.functions.hydrology import wheatbelt_screening as _w
from ryan_hydrology.functions.hydrology.flavell import AREA as AREA
from ryan_hydrology.functions.hydrology.flavell import AREAS as AREAS
from ryan_hydrology.functions.hydrology.flavell import GROWTH as GROWTH
from ryan_hydrology.functions.hydrology.flavell import K_BOUNDS as K_BOUNDS
from ryan_hydrology.functions.hydrology.flavell import LEINSTER as LEINSTER
from ryan_hydrology.functions.hydrology.flavell import SLOPE as SLOPE
from ryan_hydrology.functions.hydrology.flavell import WHEAT as WHEAT
from ryan_hydrology.functions.hydrology.flavell import Growth as Growth
from ryan_hydrology.functions.hydrology.flavell import kimberley as kimberley
from ryan_hydrology.functions.hydrology.flavell import leinster as leinster
from ryan_hydrology.functions.hydrology.flavell import wheatbelt as wheatbelt
from ryan_hydrology.functions.hydrology.regional_comparison import Comparison as Comparison
from ryan_hydrology.functions.hydrology.regional_comparison import Factor as Factor
from ryan_hydrology.functions.hydrology.regional_comparison import fringe_warning as fringe_warning
from ryan_hydrology.functions.hydrology.regional_comparison import interpolate as interpolate

g = _g
k = _k
w = _w
