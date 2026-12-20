"""Hand-derived synthetic flows in m³/s, independent of any project."""

from dataclasses import replace

import pytest

from ryan_library.functions.hydrology.storm_robustness import StormPeak, StormReview, review_storms


def _rows(short: tuple[float, ...], long: tuple[float, ...]) -> list[StormPeak]:
    return [
        StormPeak("A/existing/1% AEP", f"{duration}-{tp}", duration, tp, value)
        for duration, values in ((30, short), (60, long))
        for tp, value in enumerate(values, start=1)
    ]


def _review(rows: list[StormPeak]) -> StormReview:
    return review_storms(rows, durations_min=(60, 30), tps=(1, 2, 3, 4))


def test_hand_calculated_sensitivity_and_permutation() -> None:
    # 30 min median (8 + 12)/2 = 10, 60 min median 9.
    rows = _rows((12, 5, 14, 8), (9, 9, 9, 9))
    result = _review(rows)
    assert result == _review(rows[::-1])
    assert result.critical_durations_min == (30,)
    assert result.gap_m3s == 1
    assert result.gap_percent == 10
    first, second = result.ranked
    assert (first.minimum_m3s, first.median_m3s, first.maximum_m3s) == (5, 10, 14)
    assert first.representative.run_id == "30-1"
    assert first.representative_excess_m3s == 2
    assert second.representative.tp == 3
    assert len(result.omissions) == 8
    assert [(x.removed.run_id, x.revised_duration_median_m3s, x.critical_durations_min) for x in result.changes] == [
        ("30-1", 8, (60,)),
        ("30-3", 8, (60,)),
    ]


def test_ties_broken_and_created_by_omission() -> None:
    tied = _review(_rows((1, 2, 4, 5), (3, 3, 3, 3)))
    assert tied.critical_durations_min == (30, 60)
    assert tied.gap_percent == 0
    assert [x.critical_durations_min for x in tied.changes] == [(30,), (30,), (60,), (60,)]
    created = _review(_rows((1, 2, 4, 5), (2, 2, 2, 2)))
    assert [x.critical_durations_min for x in created.changes] == [(30, 60), (30, 60)]


def test_all_zero_odd_population() -> None:
    result = review_storms(_rows((0, 0, 0), (0, 0, 0)), durations_min=[30, 60], tps=[1, 2, 3])
    assert result.changes == ()
    assert result.gap_percent is None
    assert result.ranked[0].representative.tp == 2


@pytest.mark.parametrize("value", [-1, float("nan"), float("inf"), True])
def test_unusable_discharge(value: float) -> None:
    with pytest.raises(ValueError, match="discharge"):
        _review(_rows((1, 2, 3, value), (2, 3, 4, 5)))


def test_population_and_identity() -> None:
    rows = _rows((1, 2, 3, 4), (2, 3, 4, 5))
    with pytest.raises(ValueError, match=r"missing.*60, 4"):
        _review(rows[:-1])
    for invalid, reason in (
        (replace(rows[0], run_id="other"), "duplicate duration"),
        (replace(rows[-1], tp=5), "unexpected"),
        (replace(rows[-1], cohort="different"), "mixed"),
        (replace(rows[-1], run_id=" "), "required"),
        (replace(rows[-1], run_id=rows[0].run_id), "duplicate run"),
    ):
        with pytest.raises(ValueError, match=reason):
            _review([*rows[:-1], invalid])


@pytest.mark.parametrize("plan", [(), (1,), (1, 1), (1, 0), (1, True)])
def test_invalid_plan(plan: tuple[int, ...]) -> None:
    with pytest.raises(ValueError, match="tps"):
        review_storms([], durations_min=[30, 60], tps=plan)


def test_ten_patterns_arithmetic_ranking_can_reverse_upper_middle_order() -> None:
    rows = _rows((1, 2, 3, 4, 5, 15, 16, 17, 18, 19), (11,) * 10)
    result = review_storms(rows, durations_min=[30, 60], tps=range(1, 11))
    assert result.critical_durations_min == (60,)
    assert result.gap_percent == pytest.approx(100 / 11, abs=1e-12)
    assert result.ranked[1].median_m3s == 10
    assert result.ranked[1].representative.peak_m3s == 15
    assert {change.removed.tp for change in result.changes} == {1, 2, 3, 4, 5}
    assert len(result.changes) == 5
