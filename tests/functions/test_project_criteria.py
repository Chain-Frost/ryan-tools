"""Synthetic signed values in metres. Expected results follow direct comparisons, with no rounding."""

from dataclasses import replace
from math import inf, nan, nextafter

import pytest

from ryan_library.functions.project_criteria import Criterion, Observation, assess_project

RULE = Criterion(
    rule_id="P1",
    asset="House",
    metric="afflux",
    unit="m",
    operator="<=",
    limit=0.125,
    clause="Synthetic rev A §1",
    cases=("early", "middle", "late"),
)
ROW = Observation(asset="House", metric="afflux", case="early", unit="m", value=-0.25, source="synthetic #1")


def test_multi_asset_matrix_preserves_order_and_provenance() -> None:
    lower = replace(
        RULE,
        asset="Bridge",
        metric="clearance",
        rule_id="B1",
        operator=">=",
        limit=2.0,
        clause="Synthetic rev A §2",
        cases=("early", "late"),
    )
    late = replace(ROW, case="late", value=0.125, source="synthetic #2")
    middle = replace(late, case="middle", source="synthetic #3")
    bridge = replace(ROW, asset="Bridge", metric="clearance", source="synthetic #4", value=2.25)
    rows = [late, bridge, middle, ROW, replace(bridge, case="late", source="synthetic #5", value=1.75)]
    result = assess_project([RULE, lower], rows)
    assert result == assess_project([RULE, lower], list(reversed(rows)))
    house, crossing = result
    assert house.criterion == RULE
    assert [check.observation for check in house.checks] == [ROW, middle, late]
    assert house.status == "pass"
    assert house.governing_cases == ("middle", "late")
    assert crossing.status == "fail"
    assert crossing.governing_cases == ("late",)
    assert crossing.unverified_cases == ()
    assert [check.status for check in crossing.checks] == ["pass", "fail"]


def test_shared_observation_strict_and_inclusive_boundaries() -> None:
    base = replace(RULE, cases=("early",), limit=-0.25)
    rules = [
        base,
        replace(base, rule_id="P2", operator="<"),
        replace(base, rule_id="P3", operator=">"),
        replace(base, rule_id="P4", operator=">="),
    ]
    assert [r.status for r in assess_project(rules, [ROW])] == ["pass", "fail", "fail", "pass"]
    nearby = replace(ROW, value=nextafter(-0.25, inf))
    assert assess_project([base], [nearby])[0].status == "fail"


def test_incomplete_evidence_does_not_confer_a_pass_or_a_governing_case() -> None:
    observations = [replace(ROW, value=None), replace(ROW, case="late", source=None, value=9.0)]
    result = assess_project([RULE], observations)[0]
    assert result.status == "unverified"
    assert result.unverified_cases == RULE.cases
    assert [row.reason for row in result.checks] == ["unresolved value", "missing observation", "missing source"]
    assert result.checks[-1].observation == observations[-1]
    assert result.governing_cases == ()
    assert assess_project([RULE], [ROW])[0].status == "unverified"
    failed = assess_project([RULE], [replace(ROW, value=0.25)])[0]
    assert failed.status == "fail"
    assert failed.unverified_cases == ("middle", "late")
    assert failed.governing_cases == ()


def test_invalid_plan_and_evidence_rejected() -> None:
    with pytest.raises(ValueError, match="empty criteria"):
        assess_project([], [])
    with pytest.raises(ValueError, match="duplicate rule"):
        assess_project([RULE, RULE], [])
    with pytest.raises(ValueError, match="inconsistent planned units"):
        assess_project([RULE, replace(RULE, rule_id="P2", unit="cm")], [])
    with pytest.raises(ValueError, match="duplicate observation"):
        assess_project([RULE], [ROW, ROW])
    with pytest.raises(ValueError, match="unplanned"):
        assess_project([RULE], [replace(ROW, asset="Unknown")])
    with pytest.raises(ValueError, match="expected m"):
        assess_project([RULE], [replace(ROW, unit="mm")])
    with pytest.raises(ValueError, match="unsupported operator"):
        replace(RULE, operator="=")
    with pytest.raises(ValueError, match="duplicate case"):
        replace(RULE, cases=("early", "early"))
    with pytest.raises(ValueError, match="non-empty tuple"):
        replace(RULE, cases=())
    with pytest.raises(ValueError, match="non-empty tuple"):
        replace(RULE, cases="early")
    with pytest.raises(ValueError, match="clause"):
        replace(RULE, clause=" ")
    with pytest.raises(ValueError, match="source"):
        replace(ROW, source=" ")


@pytest.mark.parametrize("bad", [inf, -inf, nan, True, "0.125"])
def test_numeric_checks(bad: object) -> None:
    with pytest.raises(ValueError, match="finite"):
        replace(RULE, limit=bad)
    with pytest.raises(ValueError, match="finite"):
        replace(ROW, value=bad)


def test_same_scale_aliases_preserve_evidence_and_governing_cases() -> None:
    base = replace(RULE, cases=("early",), limit=-0.25)
    alias_rule = replace(base, rule_id="P2", unit="meter")
    observed = replace(ROW, unit="metre")
    results = assess_project([base, alias_rule], [observed])
    for result in results:
        assert result.status == "pass"
        assert result.governing_cases == ("early",)
        assert result.checks[0].observation is observed
    with pytest.raises(ValueError, match="expected m"):
        assess_project([base], [replace(observed, unit="mm")])
    with pytest.raises(ValueError, match="expected m"):
        assess_project([base], [replace(observed, unit="m/s")])
