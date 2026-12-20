"""Independent analytical area/overlap oracles; portable, no GIS dependency."""

import math

import pytest

from ryan_library.functions.hydrology.catchment_characterisation.comparison import (
    compare_areas,
    exceeds_review_limits,
)


def test_rectangles_overlap() -> None:
    # [0,10]x[0,10] and [5,15]x[0,20]: shared 5*10 square metres.
    result = compare_areas(100, 200, 50)
    assert result.reference_area_m2 == 100
    assert result.derived_area_m2 == 200
    assert result.intersection_m2 == 50
    assert result.union_m2 == 250
    assert result.extra_m2 == 150
    assert result.missed_m2 == 50
    assert result.symmetric_difference_m2 == 200
    assert result.area_difference_pct == 100
    assert result.iou == 0.2


@pytest.mark.parametrize(
    ("ref", "area", "intersection", "pct", "iou"),
    [
        (100.0, 100.0, 100.0, 0.0, 1.0),  # identical
        (100.0, 100.0, 0.0, 0.0, 0.0),  # equally sized but disjoint
        (100.0, 25.0, 25.0, -75.0, 0.25),  # nested
        (25.0, 100.0, 25.0, 300.0, 0.25),  # reverse comparison has a different denominator
    ],
)
def test_limits_and_sign(ref: float, area: float, intersection: float, pct: float, iou: float) -> None:
    result = compare_areas(ref, area, intersection)
    assert result.area_difference_pct == pct
    assert result.iou == iou
    assert not exceeds_review_limits(result, max_abs_area_difference_pct=abs(pct), min_iou=iou)


def test_equal_area_wrong_location_triggers_overlap_review() -> None:
    result = compare_areas(10, 10, 0)
    assert exceeds_review_limits(result, max_abs_area_difference_pct=5, min_iou=0.9)


def test_area_difference_review_even_with_allowed_overlap() -> None:
    result = compare_areas(100, 200, 100)
    assert exceeds_review_limits(result, max_abs_area_difference_pct=99, min_iou=0.5)


@pytest.mark.parametrize("inputs", [(0, 1, 0), (1, 0, 0), (1, 1, -1), (1, 1, 1.1), (1, math.inf, 0), (1, 1, math.nan)])
def test_invalid_areas(inputs: tuple[float, float, float]) -> None:
    with pytest.raises(ValueError):
        compare_areas(*inputs)


@pytest.mark.parametrize(("pct", "iou"), [(-1, 0.5), (math.nan, 0.5), (1, -0.1), (1, 1.01), (1, math.inf)])
def test_invalid_limits(pct: float, iou: float) -> None:
    with pytest.raises(ValueError):
        exceeds_review_limits(compare_areas(100, 100, 100), max_abs_area_difference_pct=pct, min_iou=iou)
