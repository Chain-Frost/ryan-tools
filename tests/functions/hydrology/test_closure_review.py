"""Observed event endpoints with incomplete coverage and censored observations."""

from dataclasses import replace

import pytest

from ryan_library.functions.hydrology.closure_review import review_road_closures
from ryan_library.functions.hydrology.roadway_closure import EventIdentity, HydraulicSeries, TrafficabilityPolicy

POLICY = TrafficabilityPolicy("depth", 0.25, "Test criterion")
OPEN = HydraulicSeries(EventIdentity("Source 1", "R", "Base", "touch", "120m", "TP01"), (0, 2, 4), depth=(0, 0.25, 0))
CLOSED = HydraulicSeries(replace(OPEN.identity, aep="over", source="Source 2"), OPEN.times_hours, depth=(0, 0.5, 0))


def test_observed_bracket_with_gaps_and_censoring() -> None:
    gap = HydraulicSeries(replace(OPEN.identity, aep="gap"), (0, 4), depth=(0, 0))
    censored = replace(CLOSED, identity=replace(CLOSED.identity, aep="end"), depth=(0, 0.5, 0.5))
    dry = replace(OPEN, identity=replace(OPEN.identity, aep="dry"), depth=(0, 0, 0))
    plan = {"dry": 50.0, "touch": 20.0, "missing": 15.0, "gap": 12.0, "over": 10.0, "end": 5.0}
    result = review_road_closures(
        [CLOSED, censored, gap, dry, OPEN], POLICY, location="R", aep_percent=plan, max_gap_hours=2
    )
    assert result.assessment.status == "fail"
    assert result.assessment.unverified_cases == ("missing", "gap")
    assert result.assessment.governing_cases == ()
    assert len(result.events) == 4
    assert "Unsupported observation gap" in result.rejected["gap"]
    assert result.rarest_open_pct == 20
    assert result.most_frequent_closed_pct == 10
    assert not result.reversal
    assert result.events["touch"].result.closure_count == 0
    crossing = result.events["over"].result
    assert (crossing.first_closure_hours, crossing.final_reopening_hours, crossing.total_hours) == (1, 3, 2)
    end = result.events["end"].result
    assert end.censored
    assert end.total_hours == 3
    assert end.final_reopening_hours is None


def test_reversal_and_missing_source() -> None:
    plan = {"over": 50.0, "touch": 10.0}
    result = review_road_closures([CLOSED, OPEN], POLICY, location="R", aep_percent=plan, max_gap_hours=2)
    assert result.reversal
    assert result.assessment.governing_cases == ("over",)
    unknown = replace(CLOSED, identity=replace(CLOSED.identity, source=""))
    incomplete = review_road_closures([unknown, OPEN], POLICY, location="R", aep_percent=plan, max_gap_hours=2)
    assert incomplete.assessment.status == "unverified"
    assert incomplete.most_frequent_closed_pct is None
    assert incomplete.rejected == {"over": "Missing source"}


@pytest.mark.parametrize("p", [0, -1, 101, float("nan"), True, 10])
def test_bad_schedule(p: float) -> None:
    with pytest.raises(ValueError, match="AEP"):
        review_road_closures([], POLICY, location="R", aep_percent={"touch": p, "over": 10}, max_gap_hours=1)


def test_reject_mixed_or_ambiguous_events() -> None:
    for identity in (
        OPEN.identity,
        replace(CLOSED.identity, scenario="Other"),
        replace(CLOSED.identity, location="X"),
        replace(CLOSED.identity, aep="missing"),
    ):
        with pytest.raises(ValueError, match=r"scenario|Unplanned"):
            review_road_closures(
                [OPEN, replace(CLOSED, identity=identity)],
                POLICY,
                location="R",
                aep_percent={"touch": 50, "over": 10},
                max_gap_hours=2,
            )
