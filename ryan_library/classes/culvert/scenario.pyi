from dataclasses import dataclass as dataclass
from math import isfinite as isfinite

from culvert_solver import TailwaterBoundary as TailwaterBoundary
from culvert_solver import TailwaterInput as TailwaterInput
from ryan_core.functions.numeric_validation import finite_float as finite_float
from ryan_core.functions.numeric_validation import positive_float as positive_float
from ryan_crossings.classes.culvert.scenario import Scenario as Scenario
