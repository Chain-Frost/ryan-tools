from dataclasses import dataclass as dataclass
from dataclasses import field as field
from fractions import Fraction as Fraction
from functools import cache as cache
from math import isfinite as isfinite
from typing import TYPE_CHECKING as TYPE_CHECKING

from ryan_core.functions.engineering_units import Quantity as Quantity
from ryan_core.functions.engineering_units import convert_exact as convert_exact
from ryan_core.functions.engineering_units import convert_value as convert_value
from ryan_core.functions.engineering_units import is_known_unit as is_known_unit
