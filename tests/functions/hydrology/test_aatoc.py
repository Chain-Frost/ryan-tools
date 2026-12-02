"""Analytically soluble annualisation and design-ensemble selection."""

from math import expm1

import pytest

from ryan_library.functions.hydrology.aatoc import FrequencyDuration, annualise_closure
from ryan_library.functions.hydrology.aatoc_selection import DesignEvent, select_critical_durations
from ryan_library.functions.hydrology.roadway_closure import EventIdentity


def test_annual_maximum_probability_integral_and_contributions() -> None:
    result = annualise_closure(
        [FrequencyDuration(0.2, 8, "rare"), FrequencyDuration(0.6, 4, "frequent")],
        basis="annual_maximum_aep",
        rare_tail_hours=10,
        frequent_zero_cutoff=1,
        method_provenance="D(p)=10(1-p), synthetic",
    )
    assert result.complete
    assert result.integrated_hours_per_year == pytest.approx(5)
    assert [part.hours_per_year for part in result.contributions] == pytest.approx([1.8, 2.4, 0.8])
    assert result.integration_units == "fractional AEP"
    assert "Annual-maximum" in result.estimate_label


def test_event_rate_and_poisson_conversion() -> None:
    rate = annualise_closure(
        [FrequencyDuration(0.5, 4, "a"), FrequencyDuration(1.5, 2, "b")],
        basis="event_rate",
        rare_tail_hours=4,
        frequent_zero_cutoff=2.5,
        method_provenance="piecewise linear in rate",
    )
    probability = annualise_closure(
        [FrequencyDuration(-expm1(-0.5), 4, "a"), FrequencyDuration(-expm1(-1.5), 2, "b")],
        basis="poisson_aep",
        rare_tail_hours=4,
        frequent_zero_cutoff=2.5,
        method_provenance="Poisson assumption",
    )
    assert rate.complete
    assert probability.complete
    assert rate.integrated_hours_per_year == pytest.approx(6)
    assert probability.integrated_hours_per_year == pytest.approx(6)
    assert probability.integration_units == "events/year"


def test_uncovered_tails_are_partial_and_zero_is_valid() -> None:
    result = annualise_closure(
        [FrequencyDuration(0.1, 0, "dry"), FrequencyDuration(0.3, 0, "dry")],
        basis="event_rate",
        rare_tail_hours=None,
        frequent_zero_cutoff=None,
        method_provenance="observed only",
    )
    assert not result.complete
    assert not result.rare_tail_covered
    assert not result.frequent_tail_covered
    assert result.integrated_hours_per_year == 0


@pytest.mark.parametrize("frequency", [1, 1.1, 100])
def test_invalid_poisson_aep(frequency: float) -> None:
    with pytest.raises(ValueError):
        annualise_closure(
            [FrequencyDuration(frequency, 2, "bad")],
            basis="poisson_aep",
            rare_tail_hours=None,
            frequent_zero_cutoff=None,
            method_provenance="test",
        )


def test_duplicate_points_and_conflicting_cutoff() -> None:
    point = FrequencyDuration(0.1, 2, "a")
    with pytest.raises(ValueError):
        annualise_closure(
            [point, point],
            basis="event_rate",
            rare_tail_hours=None,
            frequent_zero_cutoff=None,
            method_provenance="test",
        )
    with pytest.raises(ValueError):
        annualise_closure(
            [point], basis="event_rate", rare_tail_hours=2, frequent_zero_cutoff=0.1, method_provenance="test"
        )


def _ensemble() -> list[DesignEvent]:
    return [
        DesignEvent(
            0.1,
            storm,
            EventIdentity("source", "Road", "Existing", "10p", str(storm), tp),
            hours,
            False,
            "threshold=1; linear",
        )
        for storm, durations in ((1.0, (0, 2, 4, 6)), (2.0, (1, 3, 5, 7)))
        for tp, hours in zip(("TP01", "TP02", "TP03", "TP04"), durations, strict=True)
    ]


def test_complete_ensemble_upper_median_and_mean() -> None:
    events = _ensemble()
    upper = select_critical_durations(
        events,
        expected_frequencies=[0.1],
        expected_storm_hours=[1, 2],
        expected_tps=["TP01", "TP02", "TP03", "TP04"],
        tp_statistic="upper_median",
    )[0]
    mean = select_critical_durations(
        events,
        expected_frequencies=[0.1],
        expected_storm_hours=[1, 2],
        expected_tps=["TP01", "TP02", "TP03", "TP04"],
        tp_statistic="mean",
    )[0]
    assert upper.critical_storm_hours == 2
    assert upper.point.closure_hours == 5
    assert upper.representative_tp == "TP03"
    assert mean.point.closure_hours == 4
    assert mean.representative_tp is None
    assert len(upper.events) == 8


def test_missing_tp_rejected() -> None:
    with pytest.raises(ValueError):
        select_critical_durations(
            _ensemble()[:-1],
            expected_frequencies=[0.1],
            expected_storm_hours=[1, 2],
            expected_tps=["TP01", "TP02", "TP03", "TP04"],
            tp_statistic="upper_median",
        )
