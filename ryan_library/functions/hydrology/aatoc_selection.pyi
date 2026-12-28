from collections.abc import Sequence as Sequence
from dataclasses import dataclass as dataclass
from itertools import product as product
from math import isfinite as isfinite
from typing import Literal as Literal

from ryan_core.functions import ensemble_settings as _params
from ryan_core.functions.ensemble_statistics import EnsembleSummary as EnsembleSummary
from ryan_hydrology.functions.hydrology.aatoc import FrequencyDuration as FrequencyDuration
from ryan_hydrology.functions.hydrology.aatoc_selection import DesignEvent as DesignEvent
from ryan_hydrology.functions.hydrology.aatoc_selection import DurationSelection as DurationSelection
from ryan_hydrology.functions.hydrology.aatoc_selection import TPStatistic as TPStatistic
from ryan_hydrology.functions.hydrology.aatoc_selection import annualisation_policy as annualisation_policy
from ryan_hydrology.functions.hydrology.aatoc_selection import select_critical_durations as select_critical_durations
from ryan_hydrology.functions.hydrology.roadway_closure import ClosureAssessment as ClosureAssessment
from ryan_hydrology.functions.hydrology.roadway_closure import EventIdentity as EventIdentity

params = _params
