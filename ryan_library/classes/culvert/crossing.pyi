from dataclasses import dataclass as dataclass
from enum import StrEnum as StrEnum
from functools import partial as partial
from itertools import pairwise as pairwise
from typing import TypeAlias as TypeAlias

from culvert_solver import CspCorrugation as CspCorrugation
from culvert_solver import SourceReference as SourceReference
from ryan_core.functions.numeric_validation import finite_float as finite_float
from ryan_core.functions.numeric_validation import positive_float as positive_float
from ryan_crossings.classes.culvert.crossing import BarrelDefinition as BarrelDefinition
from ryan_crossings.classes.culvert.crossing import CircularBarrelDefinition as CircularBarrelDefinition
from ryan_crossings.classes.culvert.crossing import CrossingDefinition as CrossingDefinition
from ryan_crossings.classes.culvert.crossing import CulvertGroupDefinition as CulvertGroupDefinition
from ryan_crossings.classes.culvert.crossing import CulvertMaterialName as CulvertMaterialName
from ryan_crossings.classes.culvert.crossing import (
    HorizontalEllipseBarrelDefinition as HorizontalEllipseBarrelDefinition,
)
from ryan_crossings.classes.culvert.crossing import RectangularBarrelDefinition as RectangularBarrelDefinition
from ryan_crossings.classes.culvert.crossing import RoadwayCrestPointDefinition as RoadwayCrestPointDefinition
from ryan_crossings.classes.culvert.crossing import RoadwayDefinition as RoadwayDefinition
from ryan_crossings.classes.culvert.crossing import RoadwayOvertoppingDefinition as RoadwayOvertoppingDefinition
from ryan_crossings.classes.culvert.crossing import RoadwayProfileDefinition as RoadwayProfileDefinition
from ryan_crossings.classes.culvert.crossing import RoadwaySurfaceName as RoadwaySurfaceName
