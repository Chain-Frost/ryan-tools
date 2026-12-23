"""Lightweight choices for editable storm-report wrappers, with equivalent text settings."""

from argparse import ArgumentParser
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Literal, Self, TypeAlias

from .ensemble_statistics import EnsembleSummary, summarise_ensemble, summarise_ordered_peaks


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
    "Choose the critical duration by the highest calculated statistic (statistic) or by the highest "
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


class STAT(_Choice):
    """Calculate a value for each duration independently of event selection."""

    MEAN = "mean"
    MEDIAN = "median"
    MEDIAN_LOWER = "median_lower"
    MEDIAN_UPPER = "median_upper"


class REP(_Choice):
    """Choose a contributing event relative to the calculated value or by rank."""

    NONE = "none"
    NEAREST_LOWER = "nearest_lower"
    NEAREST_UPPER = "nearest_upper"
    AT_OR_BELOW = "at_or_below"
    AT_OR_ABOVE = "at_or_above"
    LOWER_MIDDLE = "lower_middle"
    UPPER_MIDDLE = "upper_middle"


Statistic: TypeAlias = STAT | Literal["mean", "median", "median_lower", "median_upper"]
Representative: TypeAlias = (
    REP
    | Literal["none", "nearest_lower", "nearest_upper", "at_or_below", "at_or_above", "lower_middle", "upper_middle"]
)

STAT_HELP = (
    "Calculate the arithmetic mean, conventional median (average the middle pair), "
    "or lower/upper median (fifth/sixth of ten ascending values). This does not select a run."
)
REP_HELP = (
    "Select a run independently. nearest_lower/nearest_upper break equal distances down/up. "
    "at_or_below/at_or_above choose the closest on that side. lower_middle/upper_middle choose by rank. "
    "Use none for no event and statistic ranking."
)


@dataclass(frozen=True, slots=True)
class Policy:
    """Resolved choices for one product. Use policy() for editable or CLI settings."""

    statistic: STAT
    representative: REP
    critical_ranking: RANK

    def __post_init__(self) -> None:
        if self.representative == REP.NONE and self.critical_ranking == RANK.REPRESENTATIVE:
            msg = "Cannot rank by representative with representative=none. Use critical_ranking=statistic."
            raise ValueError(msg)

    def summarise(self, values: Sequence[float]) -> EnsembleSummary:
        """Summarise finite contributors in stable source order."""
        return summarise_ensemble(values, statistic=self.statistic.value, representative=self.representative.value)

    def summarise_ordered(self, values: list[float]) -> EnsembleSummary:
        """Use a peak group's already validated, finite, ascending values in stable source order."""
        return summarise_ordered_peaks(values, self.statistic.value, self.representative.value)

    def describe(self) -> str:
        """Record the resolved choices including implicit defaults."""
        return f"statistic={self.statistic}, representative={self.representative}, critical_ranking={self.critical_ranking}"


def policy(
    statistic: str | None = None,
    representative: str | None = None,
    critical_ranking: str | None = None,
    *,
    default_statistic: str,
    default_representative: str,
    default_ranking: str = "statistic",
) -> Policy:
    """Resolve omitted choices from the product preset. Explicit 'none' disables event selection."""
    stat = STAT(default_statistic if statistic is None else statistic)
    rep = REP(default_representative if representative is None else representative)
    if critical_ranking is None:
        critical_ranking = RANK.STATISTIC if rep == REP.NONE else default_ranking
    return Policy(stat, rep, RANK(critical_ranking))


def add_selection_arguments(parser: ArgumentParser) -> None:
    """Register the same opt-in overrides across storm products."""
    parser.add_argument("--statistic", type=STAT, choices=list(STAT), help=STAT_HELP)
    parser.add_argument("--representative", type=REP, choices=list(REP), help=REP_HELP)
    parser.add_argument("--critical-ranking", type=RANK, choices=list(RANK), help=RANK_HELP)


def add_comparison_argument(parser: ArgumentParser) -> None:
    """Register named selections that use the same input population."""
    parser.add_argument(
        "--selection",
        nargs=4,
        action="append",
        metavar=("NAME", "STATISTIC", "REPRESENTATIVE", "RANKING"),
        help=f"Compare named choices on the same data. Repeat to add selections. {STAT_HELP} {REP_HELP} {RANK_HELP}",
    )


def comparison_policies(
    configured: Sequence[Sequence[str]],
    override: Sequence[Sequence[str]] | None,
    *,
    single_override: bool,
) -> dict[str, Policy]:
    """Resolve editable or repeatable CLI selections before discovering inputs."""
    if single_override:
        if override:
            msg = "Use --selection or the single-selection options in a command."
            raise ValueError(msg)
        return {}
    result: dict[str, Policy] = {}
    for spec in configured if override is None else override:
        if len(spec) != 4:
            msg = "Each selection requires NAME STATISTIC REPRESENTATIVE RANKING."
            raise ValueError(msg)
        name, statistic, representative, ranking = spec
        name = name.strip()
        if not name or name.casefold() in {item.casefold() for item in result}:
            msg = f"Expected a distinct, non-empty selection name. Received {name!r}."
            raise ValueError(msg)
        result[name] = Policy(STAT(statistic), REP(representative), RANK(ranking))
    return result
