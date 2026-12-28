from collections.abc import Sequence as Sequence
from dataclasses import dataclass as dataclass
from itertools import pairwise as pairwise
from math import fsum as fsum
from math import isfinite as isfinite
from math import sqrt as sqrt
from math import ulp as ulp
from typing import Literal as Literal

from ryan_hydrology.functions.hydrology.closure_intervals import ClosureInterval as ClosureInterval
from ryan_hydrology.functions.hydrology.closure_intervals import ClosureResult as ClosureResult
from ryan_hydrology.functions.hydrology.closure_intervals import IntervalMethod as IntervalMethod
from ryan_hydrology.functions.hydrology.closure_intervals import (
    calculate_closure_intervals as calculate_closure_intervals,
)
from ryan_hydrology.functions.hydrology.closure_intervals import calculate_state_intervals as calculate_state_intervals
from ryan_hydrology.functions.hydrology.closure_intervals import sampled_exceedance_hours as sampled_exceedance_hours
from ryan_hydrology.functions.hydrology.closure_intervals import validate_time_axis as validate_time_axis
