"""Lightweight choices for editable storm-report wrappers, with equivalent text settings."""

from enum import StrEnum
from typing import Literal, Self, TypeAlias


class _Choice(StrEnum):
    @classmethod
    def _missing_(cls, value: object) -> Self | None:
        if isinstance(value, str):
            key = value.strip().lower()
            for item in cls:
                if item.value == key:
                    return item
        msg = f"{value!r} is not a valid {cls.__name__}. Choose from {', '.join(item.value for item in cls)}"
        raise ValueError(msg)


class MEAN(_Choice):
    """Choose an observed response relative to the inclusive arithmetic mean."""

    NEAREST_LOWER = "nearest_lower"
    NEAREST_UPPER = "nearest_upper"
    AT_OR_BELOW = "at_or_below"
    AT_OR_ABOVE = "at_or_above"


class RANK(_Choice):
    """Choose which peak determines the critical storm duration."""

    STATISTIC = "statistic"
    REPRESENTATIVE = "representative"


class MIDDLE(_Choice):
    """Pick an actual middle observation in ascending order."""

    LOWER_MIDDLE = "lower_middle"
    UPPER_MIDDLE = "upper_middle"


class TP(_Choice):
    """Aggregate closure hours within a complete annualisation cohort."""

    MEAN = "mean"
    MEDIAN = "median"
    MEDIAN_LOWER = "median_lower"
    MEDIAN_UPPER = "median_upper"
    UPPER_MEDIAN = "upper_median"  # Existing annualisation spelling.


class RASTER(_Choice):
    """Separate the raster cell value from the source ID assigned to that cell."""

    ASC_TO_ASC = "asc_to_asc"
    ARITHMETIC = "arithmetic"
    CLOSEST_SOURCE = "closest_source"


MeanRepresentative: TypeAlias = MEAN | Literal["nearest_lower", "nearest_upper", "at_or_above", "at_or_below"]
CriticalRanking: TypeAlias = RANK | Literal["statistic", "representative"]
MedianRank: TypeAlias = MIDDLE | Literal["lower_middle", "upper_middle"]
_TPText: TypeAlias = Literal["mean", "median", "median_lower", "median_upper", "upper_median"]
TPStatistic: TypeAlias = TP | _TPText
_RasterText: TypeAlias = Literal["asc_to_asc", "closest_source", "arithmetic"]
RasterMean: TypeAlias = RASTER | _RasterText

MEAN_HELP = (
    "Choose a real run relative to the arithmetic mean including zeroes. "
    "nearest_lower and nearest_upper choose the closest response, breaking equal distances down or up. "
    "at_or_below and at_or_above always stay on the specified side of the mean."
)
RANK_HELP = (
    "Choose the critical duration by the highest calculated mean (statistic) or by the highest "
    "selected run value (representative). The two methods can select different durations."
)
MIDDLE_HELP = (
    "Sort contributing values from smallest to largest. With ten values, lower_middle selects the fifth "
    "and upper_middle the sixth. Both select the middle value for odd counts."
)
TP_HELP = (
    "For annualisation, mean averages all closure hours. Median averages the middle pair for an even count. "
    "Neither adopts a TP. median_lower and median_upper select the actual lower or upper middle TP. "
    "upper_median is an alias for median_upper."
)


def tp_statistic(value: str) -> _TPText:
    """Validate the setting and pass canonical text to the annualisation library."""
    return TP(value).value


def raster_mean(value: str) -> _RasterText:
    """Validate the setting and pass canonical text to the raster library."""
    return RASTER(value).value
