from dataclasses import dataclass as dataclass
from enum import StrEnum as StrEnum
from typing import Literal as Literal

from culvert_solver import CrossingHydraulicResult as CrossingHydraulicResult
from culvert_solver import HydraulicResultStatus as HydraulicResultStatus
from culvert_solver import ManningRoughnessSelection as ManningRoughnessSelection
from culvert_solver import RatingCurveResult as RatingCurveResult
from ryan_crossings.classes.culvert.candidate import DesignCandidate as DesignCandidate
from ryan_crossings.classes.culvert.crossing import CrossingDefinition as CrossingDefinition
from ryan_crossings.classes.culvert.results import CandidateAssessment as CandidateAssessment
from ryan_crossings.classes.culvert.results import CrossingRatingResult as CrossingRatingResult
from ryan_crossings.classes.culvert.results import DesignCriterionCheck as DesignCriterionCheck
from ryan_crossings.classes.culvert.results import DesignFailure as DesignFailure
from ryan_crossings.classes.culvert.results import DesignFailureCode as DesignFailureCode
from ryan_crossings.classes.culvert.results import DesignRankingKey as DesignRankingKey
from ryan_crossings.classes.culvert.results import DesignResult as DesignResult
from ryan_crossings.classes.culvert.results import ScenarioResult as ScenarioResult
