from dataclasses import dataclass as dataclass
from dataclasses import field as field
from itertools import pairwise as pairwise
from math import exp as exp
from math import isfinite as isfinite
from math import log as log
from re import fullmatch as fullmatch
from typing import Literal as Literal

from ryan_hydrology.functions.hydrology.regional_comparison import FLOW_UNIT as FLOW_UNIT
from ryan_hydrology.functions.hydrology.regional_comparison import Comparison as Comparison
from ryan_hydrology.functions.hydrology.regional_comparison import Factor as Factor
from ryan_hydrology.functions.hydrology.regional_comparison import Interpolation as Interpolation
from ryan_hydrology.functions.hydrology.regional_comparison import fringe_warning as fringe_warning
from ryan_hydrology.functions.hydrology.regional_comparison import interpolate as interpolate
from ryan_hydrology.functions.hydrology.regional_schema import CATCHMENT_INPUT_UNITS as CATCHMENT_INPUT_UNITS
from ryan_hydrology.functions.hydrology.units import convert_value as convert_value
