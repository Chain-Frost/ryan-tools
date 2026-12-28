"""Independent checks of signed peak deltas, evidence holds and exact tolerance boundaries."""

from dataclasses import replace
from pathlib import Path

import pandas as pd
import pytest

from ryan_library.functions import dependency_revisions as dep
from ryan_library.functions import result_revisions as result
from ryan_library.functions.file_verification import hash_file
from ryan_library.functions.tuflow.peak_revisions import ScheduledPeak, boundary_sensitivity, peak_regression
from ryan_library.functions.tuflow.population_review import Attempt, PeakKey, PopulationPlan, Receipt

SPEC = ScheduledPeak(PeakKey("R", "Site", "Level"), "Base", 2.5, "m", "0.05", "Review 1")
PLAN = {"S": SPEC}
HEADER = "item,kind,location,scenario,run_id,quantity,aep_pct,value,unit,reference\n"


def _compare(
    root: Path,
    value: str = "1.85",
    *,
    unit: str = "m",
    source: str = "row2",
    links: bool = True,
    missing: bool = False,
) -> result.RevisionReview:
    a, b = root / "a.csv", root / "b.csv"
    a.write_text(HEADER + f"S,peak,Site,Base,R,Level,2.5,1.80,{unit},row2\n", encoding="utf-8")
    item = "Unexpected" if missing else "S"
    b.write_text(HEADER + f"{item},peak,Site,Base,R,Level,2.5,{value},{unit},{source}\n", encoding="utf-8")
    return result.compare_revisions(
        a,
        b,
        previous_revision="A",
        current_revision="B",
        previous_links={"S": ("Fig 4",)} if links else {},
        current_links={item: ("Fig 4",)} if links else {},
        expected_items=PLAN,
    )


def _inputs(*, confound: bool = False, perturb: bool = True) -> dep.RevisionReview:
    roles = (dep.Role("R", "stage"), dep.Role("R", "command"))
    initial = tuple(
        dep.Record(role=role, source=role.dependency, sha256="a" * 64, active=True, evidence_ref="log1")
        for role in roles
    )
    return dep.compare_revisions(
        baseline="A",
        candidate="B",
        expected=roles,
        before=initial,
        after=[
            replace(record, sha256="b" * 64) if changed else record
            for record, changed in zip(initial, (perturb, confound), strict=True)
        ],
    )


@pytest.mark.parametrize(
    ("value", "delta", "exceeds"),
    [
        ("1.85", 0.05, False),
        ("1.750", -0.05, False),
        ("1.7499", -0.0501, True),
        ("-0.2", -2.0, True),
        ("1.8", 0.0, False),
    ],
)
def test_boundary_pair(tmp_path: Path, value: str, delta: float, *, exceeds: bool) -> None:
    review = boundary_sensitivity(
        _compare(tmp_path, value, links=False), PLAN, inputs=_inputs(), boundary="stage", distances_m={"Site": 0.0}
    )
    assert review.status == ("Review" if exceeds else "Within tolerance")
    (pair,) = review.pairs
    assert pair.delta == delta
    assert pair.exceeds is exceeds
    assert pair.before.value == "1.80"
    assert pair.after.value == value
    assert pair.distance_m == 0.0
    assert pair.scheduled.tolerance_reference == "Review 1"


def test_boundary_withholds_all_pairs(tmp_path: Path) -> None:
    base = _compare(tmp_path)
    for results, inputs in (
        (base, _inputs(confound=True)),
        (base, _inputs(perturb=False)),
        (base, replace(_inputs(), rows=())),
        (_compare(tmp_path, unit="ft"), _inputs()),
        (_compare(tmp_path, missing=True), _inputs()),
    ):
        review = boundary_sensitivity(results, PLAN, inputs=inputs, boundary="stage", distances_m={"Site": 125})
        assert review.status == "Hold"
        assert review.holds
        assert not review.pairs
    for distance in (-1, float("nan"), float("inf")):
        with pytest.raises(ValueError, match="distance"):
            boundary_sensitivity(base, PLAN, inputs=_inputs(), boundary="stage", distances_m={"Site": distance})
    with pytest.raises(ValueError, match="revision labels"):
        boundary_sensitivity(
            base, PLAN, inputs=replace(_inputs(), baseline="C"), boundary="stage", distances_m={"Site": 1}
        )


def _source(folder: Path, peak: float) -> tuple[PopulationPlan, pd.DataFrame]:
    folder.mkdir()
    log = folder / "R.tlf"
    log.write_text("Final Times\nClock Time: [2 h]\nSimulation FINISHED\n", encoding="utf-8")
    csv = folder / "R.csv"
    csv.write_text(str(peak), encoding="utf-8")
    plan = PopulationPlan(
        folder.name, (SPEC.key,), (Attempt("R", "R", 1, log, 0),), (Receipt("R", csv, hash_file(csv).hex()),)
    )
    return plan, pd.DataFrame([{"internalName": "R", "Location": "Site", "Type": "Level", "path": csv, "AbsMax": peak}])


def test_regression_requires_source_values_and_receipts(tmp_path: Path) -> None:
    a, old = _source(tmp_path / "A", 1.8)
    b, new = _source(tmp_path / "B", 1.85)

    def check(results: result.RevisionReview) -> str:
        return peak_regression(
            results, PLAN, previous_plan=a, previous_peaks=old, current_plan=b, current_peaks=new
        ).status

    assert check(_compare(tmp_path)) == "Within tolerance"
    assert check(_compare(tmp_path, source="other")) == "Review"
    assert check(_compare(tmp_path, links=False)) == "Hold"
    assert check(_compare(tmp_path, "1.86")) == "Hold"
    with pytest.raises(ValueError, match="scheduled item"):
        check(replace(_compare(tmp_path), expected_items=None))
    b.receipts[0].path.write_text("changed", encoding="utf-8")
    assert check(_compare(tmp_path)) == "Hold"


@pytest.mark.parametrize("invalid", ["-1", "NaN", "1e-5", "", "0.000000000000001"])
def test_tolerance_requires_nonnegative_bounded_fixed_point(invalid: str) -> None:
    with pytest.raises(ValueError):
        replace(SPEC, tolerance=invalid)


def test_site_gap_suppresses_an_otherwise_valid_boundary_delta(tmp_path: Path) -> None:
    _compare(tmp_path)
    with (tmp_path / "a.csv").open("a", encoding="utf-8") as stream:
        stream.write("F,peak,Far,Base,R,Level,2.5,1.65,m,row3\n")
    schedule = {"S": SPEC, "F": replace(SPEC, key=PeakKey("R", "Far", "Level"))}
    results = result.compare_revisions(
        tmp_path / "a.csv",
        tmp_path / "b.csv",
        previous_revision="A",
        current_revision="B",
        previous_links={},
        current_links={},
        expected_items=schedule,
    )
    distances = {"Site": 50.0, "Far": 290.0}
    review = boundary_sensitivity(results, schedule, inputs=_inputs(), boundary="stage", distances_m=distances)
    assert review.holds == ("B: missing F",)
    assert review.pairs == ()
    schedule["F"] = replace(schedule["F"], aep_pct=5)
    with pytest.raises(ValueError, match="one scenario"):
        boundary_sensitivity(results, schedule, inputs=_inputs(), boundary="stage", distances_m=distances)
