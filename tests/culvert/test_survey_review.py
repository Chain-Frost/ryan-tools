"""Independent circular geometry checks, without invoking a hydraulic solver."""

from dataclasses import replace

import pytest

from ryan_library.functions.culvert.survey_review import CircularGeometry, review_circular_geometry

SURVEY = CircularGeometry(
    asset_id="A",
    inlet_invert=5,
    outlet_invert=4.5,
    length=20,
    diameter=900,
    barrel_count=2,
    elevation_and_length_unit="m",
    diameter_unit="mm",
    vertical_datum="Local benchmark",
    source="Survey A",
)
MODEL = replace(SURVEY, source="Network A")


def test_pair_by_id_preserves_direction_and_scoped_approval() -> None:
    adverse = replace(SURVEY, asset_id="B", inlet_invert=4, source="Survey B")
    model = replace(adverse, source="Network B")
    rows = review_circular_geometry([SURVEY, adverse], [model, MODEL], adverse_approvals={"A": "Not applicable"})
    assert rows["A"].holds == ()
    assert rows["A"].survey == SURVEY
    assert rows["A"].model == MODEL
    assert rows["B"].holds == ("unapproved adverse grade",)
    assert SURVEY.grade_percent == 2.5
    assert model.grade_percent == -2.5
    reviewed = review_circular_geometry([adverse], [model], adverse_approvals={"B": "Decision 2"})["B"]
    assert reviewed.holds == ()
    assert reviewed.adverse_approval == "Decision 2"
    swapped = replace(model, inlet_invert=4.5, outlet_invert=4)
    assert review_circular_geometry([adverse], [swapped], adverse_approvals={"B": "Decision 2"})["B"].holds == (
        "swapped inverts",
    )


@pytest.mark.parametrize(
    ("record", "reason"),
    [
        (replace(MODEL, inlet_invert=5.00001), "different inverts"),
        (replace(MODEL, diameter=910), "different length or diameter"),
        (replace(MODEL, barrel_count=1), "different barrel counts"),
        (replace(MODEL, barrel_count=True), "model: invalid barrel count"),
        (replace(MODEL, source="  "), "model: missing source"),
        (replace(MODEL, vertical_datum=None), "model: missing vertical datum"),
        (replace(MODEL, vertical_datum="Other"), "conflicting vertical datums"),
        (replace(MODEL, diameter_unit="m"), "model: expected inverts and length in m and diameter in mm"),
        (replace(MODEL, length=0), "model: invalid inverts, length, grade or diameter"),
        (replace(MODEL, outlet_invert=float("nan")), "model: invalid inverts, length, grade or diameter"),
    ],
)
def test_review_holds(record: CircularGeometry, reason: str) -> None:
    assert review_circular_geometry([SURVEY], [record])["A"].holds == (reason,)


def test_inventory_ambiguities_and_missing_assets() -> None:
    rows = review_circular_geometry([SURVEY], [replace(MODEL, asset_id="a")])
    assert rows["A"].holds == ("missing model asset",)
    assert rows["a"].holds == ("missing survey asset",)
    for survey, model in [
        ([SURVEY, SURVEY], [MODEL]),
        ([SURVEY], [MODEL, MODEL]),
        ([replace(SURVEY, asset_id=" A")], [MODEL]),
    ]:
        with pytest.raises(ValueError, match="asset ID"):
            review_circular_geometry(survey, model)
    with pytest.raises(ValueError, match="at least one"):
        review_circular_geometry([], [])
