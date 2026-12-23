"""Analytically soluble annualisation and design-ensemble selection."""

from dataclasses import replace
from math import expm1
from pathlib import Path
from typing import Literal

import pytest

from ryan_library.functions.hydrology.aatoc import FrequencyDuration, annualise_closure
from ryan_library.functions.hydrology.aatoc_selection import DesignEvent, TPStatistic, select_critical_durations
from ryan_library.functions.hydrology.closure_adapters import read_hydraulic_csv
from ryan_library.functions.hydrology.roadway_closure import EventIdentity, TrafficabilityPolicy, assess_trafficability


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
            EventIdentity("source", "Road", "Existing", "10p", str(storm), tp, "fixture"),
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


@pytest.mark.parametrize(
    ("statistic", "storm_hours", "closure_hours", "tp"),
    [
        ("mean", 2, 11, None),
        ("median", 2, 11, None),
        ("median_lower", 2, 11, "TP02"),
        ("median_upper", 1, 15, "TP03"),
        ("upper_median", 1, 15, "TP03"),
    ],
)
def test_critical_duration_depends_on_tp_statistic(
    statistic: TPStatistic, storm_hours: float, closure_hours: float, tp: str | None
) -> None:
    # The two middle closure durations in the shorter storm are 5 and 15.
    # A dry observation is genuine zero closure in every statistic.
    observed_hours = (0, 5, 15, 20, 11, 11, 11, 11)
    events = [replace(event, closure_hours=hours) for event, hours in zip(_ensemble(), observed_hours, strict=True)]
    selection = select_critical_durations(
        events[::-1],
        expected_frequencies=[0.1],
        expected_storm_hours=[2, 1],
        expected_tps=["TP04", "TP01", "TP03", "TP02"],
        tp_statistic=statistic,
    )[0]
    assert selection.critical_storm_hours == storm_hours
    assert selection.point.closure_hours == closure_hours
    assert selection.representative_tp == tp
    assert selection.tp_statistic == statistic
    assert f"; {statistic}; critical storm=" in selection.point.provenance


def test_equal_duration_statistics_select_shortest_storm() -> None:
    events = [replace(event, closure_hours=0) for event in _ensemble()]
    selection = select_critical_durations(
        events[::-1],
        expected_frequencies=[0.1],
        expected_storm_hours=[2, 1],
        expected_tps=["TP04", "TP03", "TP02", "TP01"],
        tp_statistic="median_upper",
    )[0]
    assert selection.critical_storm_hours == 1
    assert selection.point.closure_hours == 0
    assert selection.representative_tp == "TP03"


@pytest.mark.parametrize(
    ("ranking", "hours", "central", "observed", "score"),
    [("statistic", 2.0, 11.0, 11.0, 11.0), ("representative", 1.0, 10.0, 15.0, 15.0)],
)
def test_annualisation_integrates_the_calculated_value_at_the_governing_duration(
    ranking: Literal["statistic", "representative"], hours: float, central: float, observed: float, score: float
) -> None:
    closures = (0, 5, 15, 20, 11, 11, 11, 11)
    events = [replace(event, closure_hours=value) for event, value in zip(_ensemble(), closures, strict=True)]
    selection = select_critical_durations(
        events[::-1],
        expected_frequencies=[0.1],
        expected_storm_hours=[2, 1],
        expected_tps=["TP04", "TP03", "TP02", "TP01"],
        statistic="median",
        representative="upper_middle",
        critical_ranking=ranking,
    )[0]
    assert selection.critical_storm_hours == hours
    assert selection.point.closure_hours == central
    assert selection.representative_hours == observed
    assert selection.ranking_hours == score
    assert selection.representative_tp == "TP03"
    assert f"ranking={ranking}" in selection.point.provenance


def test_annualisation_refuses_representative_ranking_without_an_adopted_event() -> None:
    with pytest.raises(ValueError, match="representative=none"):
        select_critical_durations(
            _ensemble(),
            expected_frequencies=[0.1],
            expected_storm_hours=[1, 2],
            expected_tps=["TP01", "TP02", "TP03", "TP04"],
            representative="none",
            critical_ranking="representative",
        )


def test_missing_tp_rejected() -> None:
    with pytest.raises(ValueError):
        select_critical_durations(
            _ensemble()[:-1],
            expected_frequencies=[0.1],
            expected_storm_hours=[1, 2],
            expected_tps=["TP01", "TP02", "TP03", "TP04"],
            tp_statistic="upper_median",
        )


def test_unknown_cohort_scope_rejected() -> None:
    events = _ensemble()
    events = [replace(event, identity=replace(event.identity, source_directory="")) for event in events]
    with pytest.raises(ValueError, match="known source directory"):
        select_critical_durations(
            events,
            expected_frequencies=[0.1],
            expected_storm_hours=[1, 2],
            expected_tps=["TP01", "TP02", "TP03", "TP04"],
            tp_statistic="upper_median",
        )


@pytest.mark.parametrize("same_directory", [False, True])
def test_csv_cohort_requires_same_source_directory(tmp_path: Path, same_directory: bool) -> None:
    events: list[DesignEvent] = []
    for index, tp in enumerate(("TP01", "TP02")):
        directory = tmp_path / ("shared" if same_directory else f"run_{index}")
        directory.mkdir(exist_ok=True)
        path = directory / f"{tp}.csv"
        path.write_text("hours,Q\n0,0\n1,2\n2,0\n", encoding="utf-8")
        series = read_hydraulic_csv(
            path,
            EventIdentity("", "Road", "Existing", "10p", "0060m", tp),
            time_column="hours",
            time_to_hours=1,
            columns={"discharge": "Q"},
        )
        assessment = assess_trafficability(series, TrafficabilityPolicy("discharge", 1, "Test only"), max_gap_hours=1)
        events.append(DesignEvent.from_assessment(assessment, frequency=0.1, storm_duration_hours=1))
    if not same_directory:
        with pytest.raises(ValueError, match="different source directories"):
            select_critical_durations(
                events,
                expected_frequencies=[0.1],
                expected_storm_hours=[1],
                expected_tps=["TP01", "TP02"],
                tp_statistic="upper_median",
            )
    else:
        selected = select_critical_durations(
            events,
            expected_frequencies=[0.1],
            expected_storm_hours=[1],
            expected_tps=["TP01", "TP02"],
            tp_statistic="upper_median",
        )
        assert selected[0].point.closure_hours == 1
