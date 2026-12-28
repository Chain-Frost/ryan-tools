from collections.abc import Mapping as Mapping
from collections.abc import Sequence as Sequence
from dataclasses import dataclass as dataclass
from dataclasses import field as field
from math import isfinite as isfinite
from pathlib import Path as Path
from typing import Literal as Literal
from typing import Protocol as Protocol
from typing import cast as cast

from ryan_hydrology.functions.hydrology import flavell as flavell
from ryan_hydrology.functions.hydrology import kimberley_screening as _k
from ryan_hydrology.functions.hydrology import leinster_screening as _g
from ryan_hydrology.functions.hydrology import wheatbelt_screening as _w
from ryan_hydrology.functions.hydrology.arr1987.catalogue import METHODS as METHODS
from ryan_hydrology.functions.hydrology.arr1987.catalogue import REGIONS as REGIONS
from ryan_hydrology.functions.hydrology.arr1987.equations import index_flood as index_flood
from ryan_hydrology.functions.hydrology.arr1987.equations import rational as rational
from ryan_hydrology.functions.hydrology.arr1987.rainfall import comparison_inputs as comparison_inputs
from ryan_hydrology.functions.hydrology.arr1987.screening import Review as Review
from ryan_hydrology.functions.hydrology.method_reference import method_bounds as method_bounds
from ryan_hydrology.functions.hydrology.method_reference import method_info as method_info
from ryan_hydrology.functions.hydrology.method_reference import method_requirements as method_requirements
from ryan_hydrology.functions.hydrology.rainfall_inputs import Location as Location
from ryan_hydrology.functions.hydrology.rainfall_inputs.legacy_arr87 import (
    ARR87ContinuousResult as ARR87ContinuousResult,
)
from ryan_hydrology.functions.hydrology.regional_comparison import Comparison as Comparison
from ryan_hydrology.functions.hydrology.regional_flow import methods as _pilbara
from ryan_hydrology.functions.hydrology.regional_methods import Inputs as Inputs
from ryan_hydrology.functions.hydrology.regional_methods import Mode as Mode
from ryan_hydrology.functions.hydrology.regional_methods import Outcome as Outcome
from ryan_hydrology.functions.hydrology.regional_methods import Polygon as Polygon
from ryan_hydrology.functions.hydrology.regional_methods import Rain as Rain
from ryan_hydrology.functions.hydrology.regional_methods import Region as Region
from ryan_hydrology.functions.hydrology.regional_methods import Suggestion as Suggestion
from ryan_hydrology.functions.hydrology.regional_methods import available_methods as available_methods
from ryan_hydrology.functions.hydrology.regional_methods import compare_methods as compare_methods
from ryan_hydrology.functions.hydrology.regional_methods import map_regions as map_regions
from ryan_hydrology.functions.hydrology.regional_methods import method_catalogue as method_catalogue
from ryan_hydrology.functions.hydrology.regional_methods import suggest_methods as suggest_methods
from ryan_hydrology.functions.hydrology.regional_methods import validate_selection as validate_selection
from ryan_hydrology.functions.hydrology.regional_schema import CATCHMENT_INPUT_UNITS as CATCHMENT_INPUT_UNITS

g = _g
k = _k
pilbara = _pilbara
w = _w
