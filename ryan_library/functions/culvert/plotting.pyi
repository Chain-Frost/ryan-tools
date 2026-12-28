from collections.abc import Sequence as Sequence
from pathlib import Path as Path
from typing import TYPE_CHECKING as TYPE_CHECKING
from typing import Protocol as Protocol
from typing import cast as cast

from ryan_crossings.classes.culvert.results import CrossingRatingResult as CrossingRatingResult
from ryan_crossings.classes.culvert.results import ScenarioResult as ScenarioResult
from ryan_crossings.functions.culvert.plotting import plot_longitudinal_profile as plot_longitudinal_profile
from ryan_crossings.functions.culvert.plotting import plot_rating_curve as plot_rating_curve
from ryan_crossings.functions.culvert.plotting import save_figure as save_figure
