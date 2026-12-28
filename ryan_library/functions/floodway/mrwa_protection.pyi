from dataclasses import dataclass as dataclass
from math import isfinite as isfinite

from ryan_crossings.classes.floodway.models import FloodwayApplicabilityStatus as FloodwayApplicabilityStatus
from ryan_crossings.classes.floodway.protection import MrwaRockSlopeProtectionResult as MrwaRockSlopeProtectionResult
from ryan_crossings.classes.floodway.protection import MrwaRockVelocityBand as MrwaRockVelocityBand
from ryan_crossings.functions.floodway.mrwa_protection import (
    MRWA_CURRENT_FLOODWAY_GUIDANCE as MRWA_CURRENT_FLOODWAY_GUIDANCE,
)
from ryan_crossings.functions.floodway.mrwa_protection import (
    MRWA_CURRENT_FLOODWAY_GUIDANCE_SOURCE_ID as MRWA_CURRENT_FLOODWAY_GUIDANCE_SOURCE_ID,
)
from ryan_crossings.functions.floodway.mrwa_protection import MrwaRockSelection as MrwaRockSelection
from ryan_crossings.functions.floodway.mrwa_protection import (
    review_mrwa_rock_slope_protection as review_mrwa_rock_slope_protection,
)
from ryan_crossings.functions.floodway.mrwa_protection import (
    select_mrwa_rock_slope_protection as select_mrwa_rock_slope_protection,
)
