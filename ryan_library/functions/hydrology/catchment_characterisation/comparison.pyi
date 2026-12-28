import math as math
from dataclasses import dataclass as dataclass

from ryan_hydrology.functions.hydrology.catchment_characterisation.comparison import AreaComparison as AreaComparison
from ryan_hydrology.functions.hydrology.catchment_characterisation.comparison import compare_areas as compare_areas
from ryan_hydrology.functions.hydrology.catchment_characterisation.comparison import (
    exceeds_review_limits as exceeds_review_limits,
)
