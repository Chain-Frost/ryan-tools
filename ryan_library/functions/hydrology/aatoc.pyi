from collections.abc import Sequence as Sequence
from dataclasses import dataclass as dataclass
from itertools import pairwise as pairwise
from math import fsum as fsum
from math import isfinite as isfinite
from math import log1p as log1p
from typing import Literal as Literal

from ryan_hydrology.functions.hydrology.aatoc import AnnualisationResult as AnnualisationResult
from ryan_hydrology.functions.hydrology.aatoc import FrequencyBasis as FrequencyBasis
from ryan_hydrology.functions.hydrology.aatoc import FrequencyContribution as FrequencyContribution
from ryan_hydrology.functions.hydrology.aatoc import FrequencyDuration as FrequencyDuration
from ryan_hydrology.functions.hydrology.aatoc import RangeKind as RangeKind
from ryan_hydrology.functions.hydrology.aatoc import annualise_closure as annualise_closure
