from collections import Counter as Counter
from collections.abc import Sequence as Sequence
from math import floor as floor
from math import isfinite as isfinite
from statistics import fmean as fmean

from culvert_solver import HydraulicResultStatus as HydraulicResultStatus
from ryan_crossings.classes.culvert.uncertainty import UncertaintyStudy as UncertaintyStudy
from ryan_crossings.classes.culvert.uncertainty_results import StudyEvaluation as StudyEvaluation
from ryan_crossings.classes.culvert.uncertainty_results import StudyMetricSummary as StudyMetricSummary
from ryan_crossings.classes.culvert.uncertainty_results import StudySummary as StudySummary
from ryan_crossings.functions.culvert.uncertainty_statistics import (
    aggregate_study_evaluations as aggregate_study_evaluations,
)
