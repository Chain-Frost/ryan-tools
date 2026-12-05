"""Analytical closure interval and legacy sampled-duration regressions."""

import pytest

from ryan_library.functions.hydrology.closure_intervals import (
    calculate_closure_intervals,
    calculate_state_intervals,
    sampled_exceedance_hours,
)


def test_irregular_interpolation_signed_values_and_two_periods() -> None:
    result = calculate_closure_intervals([0, 2, 5, 7, 9], [-2, 2, -2, 2, -2], 0, max_gap_hours=3)
    assert [(item.start_hours, item.end_hours) for item in result.intervals] == [(1, 3.5), (6, 8)]
    assert result.total_hours == 4.5
    assert result.longest_hours == 2.5
    assert result.closure_count == 2
    assert result.first_closure_hours == 1
    assert result.final_reopening_hours == 8
    assert not result.censored


def test_previous_sample_hold_and_legacy_differ_at_boundary() -> None:
    result = calculate_state_intervals([0, 1, 3, 6], [True, False, True, True], max_gap_hours=3)
    assert result.total_hours == 4
    assert result.longest_hours == 3
    assert result.first_closure_hours is None
    assert result.final_reopening_hours is None
    assert result.censored
    assert sampled_exceedance_hours([2, 0, 2, 2], 1, 1) == 3


def test_continuous_closure_and_open_equality() -> None:
    result = calculate_closure_intervals([0, 2, 4], [2, 2, 2], 1, max_gap_hours=2)
    assert result.total_hours == 4
    assert result.intervals[0].start_censored
    assert result.intervals[0].end_censored
    assert sampled_exceedance_hours([2, 2, 2], 1, 2) == 6
    dry = calculate_closure_intervals([0, 2, 4], [0, 1, -2], 1, max_gap_hours=2)
    assert dry.total_hours == dry.longest_hours == dry.closure_count == 0
    assert dry.first_closure_hours is dry.final_reopening_hours is None
    assert not dry.censored


def test_exact_threshold_splits_periods() -> None:
    result = calculate_closure_intervals([0, 1, 2], [1, 0, 1], 0, max_gap_hours=1)
    assert [(item.start_hours, item.end_hours) for item in result.intervals] == [(0, 1), (1, 2)]
    assert result.closure_count == 2
    assert result.total_hours == 2


def test_zero_duration_observations() -> None:
    dry = calculate_closure_intervals([3], [0], 1, max_gap_hours=None)
    wet = calculate_closure_intervals([3], [2], 1, max_gap_hours=None)
    assert dry.total_hours == wet.total_hours == 0
    assert dry.closure_count == 0
    assert wet.closure_count == 1
    assert wet.censored
    assert wet.first_closure_hours is wet.final_reopening_hours is None


@pytest.mark.parametrize(
    ("times", "values", "gap"),
    [
        ([], [], None),
        ([0, 0], [1, 2], None),
        ([1, 0], [1, 2], None),
        ([0, float("nan")], [1, 2], None),
        ([0, float("inf")], [1, 2], None),
        ([0, 1], [1, float("nan")], None),
        ([0, 1], [1, float("inf")], None),
        ([0, 1], [1], None),
        ([0, 3], [1, 2], 1),
        ([0, 1], [1, 2], 0),
    ],
)
def test_invalid_observation_rejected(times: list[float], values: list[float], gap: float | None) -> None:
    with pytest.raises(ValueError):
        calculate_closure_intervals(times, values, 0, max_gap_hours=gap)


def test_overflow_safe_crossing() -> None:
    result = calculate_closure_intervals([0, 2], [-1e308, 1e308], 0, max_gap_hours=2)
    assert result.first_closure_hours == 1
    assert result.total_hours == 1
