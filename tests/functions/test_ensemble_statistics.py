"""Engineering statistics, actual event identity and duration-ranking contracts."""

from math import inf, nextafter

import pytest

from ryan_library.functions.ensemble_statistics import Representative, Statistic, summarise_ensemble

PEAKS = (0, 2, 3, 4, 5, 15, 16, 17, 18, 19)


@pytest.mark.parametrize(
    ("statistic", "expected"),
    [("mean", 9.9), ("mean_nonzero", 11), ("median", 10), ("median_lower", 5), ("median_upper", 15)],
)
def test_ten_member_statistics(statistic: Statistic, expected: float) -> None:
    result = summarise_ensemble(PEAKS, statistic=statistic, expected_count=10)
    assert result.value == expected
    assert result.index is None
    assert result.selected_value is None
    assert result.count == (9 if statistic == "mean_nonzero" else 10)


@pytest.mark.parametrize(
    ("rule", "position"),
    [
        ("nearest_lower", 2),
        ("nearest_upper", 0),
        ("at_or_below", 2),
        ("at_or_above", 0),
        ("upper_middle", 0),
        ("lower_middle", 2),
    ],
)
def test_selection_preserves_original_positions(rule: Representative, position: int) -> None:
    values = [15, float("nan"), 5, 0]
    result = summarise_ensemble(values, statistic="median", representative=rule, missing="exclude", exclude_zeroes=True)
    assert result.index == position
    assert result.selected_value == values[position]
    assert result.value == 10
    assert result.excluded == 2


def test_ranking_by_selected_peak_can_reverse_critical_duration() -> None:
    first = summarise_ensemble(PEAKS, statistic="median", representative="upper_middle")
    second = summarise_ensemble([11] * 10, statistic="median", representative="upper_middle")
    assert first.ranking_value("statistic") < second.ranking_value("statistic")
    assert first.ranking_value("representative") > second.ranking_value("representative")
    assert second.index == 5
    with pytest.raises(ValueError, match="adopted event"):
        summarise_ensemble(PEAKS, statistic="mean").ranking_value("representative")


def test_unique_nearest_and_ties() -> None:
    assert summarise_ensemble(PEAKS, statistic="mean", representative="nearest").index == 4
    with pytest.raises(ValueError, match="tie policy"):
        summarise_ensemble(PEAKS, statistic="median", representative="nearest")
    tied = summarise_ensemble([7, 2, 7, 2], statistic="mean", representative="nearest_upper")
    assert tied.index == 0


def test_weighted_median_uses_first_attained_half_and_excludes_zero_mass() -> None:
    values = [10, 0, 100, 2]
    weights = [2, 1, 0, 1]
    result = summarise_ensemble(values, statistic="weighted_median", weights=weights, representative="nearest")
    assert (result.value, result.index, result.count) == (2, 3, 3)
    assert summarise_ensemble(values, statistic="weighted_mean", weights=weights).value == 5.5
    assert summarise_ensemble(values, statistic="weighted_median", weights=[3, 1, 0, 1]).value == 10


def test_linear_percentiles_and_population_rejection() -> None:
    assert summarise_ensemble(PEAKS, statistic="percentile", percentile=50).value == 10
    assert summarise_ensemble([2, 4], statistic="percentile", percentile=25).value == 2.5
    with pytest.raises(ValueError, match="percentile"):
        summarise_ensemble(PEAKS, statistic="percentile", percentile=101)
    with pytest.raises(ValueError, match="Expected 11"):
        summarise_ensemble(PEAKS, statistic="mean", expected_count=11)
    with pytest.raises(ValueError, match="Non-finite"):
        summarise_ensemble([1, float("inf")], statistic="median")
    with pytest.raises(ValueError, match="No contributing"):
        summarise_ensemble([0, 0], statistic="mean_nonzero")
    with pytest.raises(ValueError, match="weights"):
        summarise_ensemble([1], statistic="mean", weights=[1])


@pytest.mark.parametrize("weights", [[-1, 2], [1], [0, 0], [1, float("nan")]])
def test_invalid_weights(weights: list[float]) -> None:
    with pytest.raises(ValueError, match=r"weight|No contributing"):
        summarise_ensemble([1, 2], statistic="weighted_mean", weights=weights)


def test_directional_selection_on_constant_fractional_values() -> None:
    result = summarise_ensemble([0.1] * 3, statistic="mean_nonzero", representative="at_or_above", expected_count=3)
    assert result.value == 0.1
    assert result.index == 0
    assert result.exclude_zeroes
    assert result.missing == "reject"
    assert result.expected_count == 3


@pytest.mark.parametrize("statistic", ["mean", "median"])
@pytest.mark.parametrize("low", [1.0, nextafter(1.0, inf), -1.0])
def test_midpoint_rounding_onto_a_sample_keeps_both_directions(statistic: Statistic, low: float) -> None:
    high = nextafter(low, inf)
    assert summarise_ensemble([high, low], statistic=statistic, representative="nearest_lower").index == 1
    assert summarise_ensemble([high, low], statistic=statistic, representative="nearest_upper").index == 0
    with pytest.raises(ValueError, match="Multiple nearest"):
        summarise_ensemble([high, low], statistic=statistic, representative="nearest")


@pytest.mark.parametrize("rule", ["nearest_lower", "nearest_upper"])
def test_exact_hits_and_unequal_populations_across_adjacent_samples(rule: Representative) -> None:
    middle = nextafter(1.0, inf)
    high = nextafter(middle, inf)
    assert summarise_ensemble([high, 1.0, middle], statistic="mean", representative=rule).index == 2
    assert summarise_ensemble([1.0, middle, middle], statistic="mean", representative=rule).index == 1
    assert summarise_ensemble([middle, 1.0, 1.0], statistic="mean", representative=rule).index == 1
    assert summarise_ensemble([0.1, 0.2, 0.3], statistic="mean", representative=rule).index == 1
