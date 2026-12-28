from dataclasses import dataclass as dataclass
from enum import StrEnum as StrEnum
from math import isfinite as isfinite
from typing import TypeAlias as TypeAlias

from culvert_solver import BoundedParameterSpec as BoundedParameterSpec
from culvert_solver import HydraulicResultStatus as HydraulicResultStatus
from culvert_solver import UniformParameterSpec as UniformParameterSpec
from ryan_crossings.classes.culvert.uncertainty import UncertaintyParameterSpec as UncertaintyParameterSpec
from ryan_crossings.classes.culvert.uncertainty import UncertaintySamplingMode as UncertaintySamplingMode
from ryan_crossings.classes.culvert.uncertainty import UncertaintyStudy as UncertaintyStudy
