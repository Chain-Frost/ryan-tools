from dataclasses import replace as replace

from ryan_crossings.classes.culvert.candidate import DesignCandidate as DesignCandidate
from ryan_crossings.classes.culvert.crossing import CircularBarrelDefinition as CircularBarrelDefinition
from ryan_crossings.classes.culvert.crossing import CrossingDefinition as CrossingDefinition
from ryan_crossings.classes.culvert.crossing import CulvertGroupDefinition as CulvertGroupDefinition
from ryan_crossings.classes.culvert.crossing import RectangularBarrelDefinition as RectangularBarrelDefinition
from ryan_crossings.functions.culvert.candidate_generation import (
    generate_circular_candidates as generate_circular_candidates,
)
from ryan_crossings.functions.culvert.candidate_generation import (
    generate_rectangular_candidates as generate_rectangular_candidates,
)
