from collections.abc import Iterable as Iterable
from dataclasses import dataclass as dataclass
from math import isfinite as isfinite

from ryan_core.functions.ensemble_statistics import summarise_ensemble as summarise_ensemble
from ryan_hydrology.functions.hydrology.storm_robustness import DurationReview as DurationReview
from ryan_hydrology.functions.hydrology.storm_robustness import Omission as Omission
from ryan_hydrology.functions.hydrology.storm_robustness import StormPeak as StormPeak
from ryan_hydrology.functions.hydrology.storm_robustness import StormReview as StormReview
from ryan_hydrology.functions.hydrology.storm_robustness import review_storms as review_storms
