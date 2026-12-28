from dataclasses import dataclass as dataclass

from ryan_hydrology.functions.hydrology import flavell as _f
from ryan_hydrology.functions.hydrology import kimberley_screening as _k
from ryan_hydrology.functions.hydrology import leinster_screening as _g
from ryan_hydrology.functions.hydrology import wheatbelt_screening as _w
from ryan_hydrology.functions.hydrology.arr1987 import catalogue as _a
from ryan_hydrology.functions.hydrology.arr1987 import equations as _eq
from ryan_hydrology.functions.hydrology.arr1987.screening import UNITS as UNITS
from ryan_hydrology.functions.hydrology.event_frequency import Basis as Basis
from ryan_hydrology.functions.hydrology.method_reference import GROUPS as GROUPS
from ryan_hydrology.functions.hydrology.method_reference import Limit as Limit
from ryan_hydrology.functions.hydrology.method_reference import MethodInfo as MethodInfo
from ryan_hydrology.functions.hydrology.method_reference import method_bounds as method_bounds
from ryan_hydrology.functions.hydrology.method_reference import method_info as method_info
from ryan_hydrology.functions.hydrology.method_reference import method_requirements as method_requirements
from ryan_hydrology.functions.hydrology.regional_flow import methods as _p

a = _a
eq = _eq
f = _f
g = _g
k = _k
p = _p
w = _w
