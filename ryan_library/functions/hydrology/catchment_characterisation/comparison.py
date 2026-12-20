"""Portable planar-area comparison arithmetic for optional physical QA."""

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class AreaComparison:
    """Areas in square metres; signed percentage relative to the reference."""

    reference_area_m2: float
    derived_area_m2: float
    intersection_m2: float
    union_m2: float
    extra_m2: float
    missed_m2: float
    symmetric_difference_m2: float
    area_difference_pct: float
    iou: float


def compare_areas(reference_m2: float, derived_m2: float, intersection_m2: float) -> AreaComparison:
    """Compare nonempty polygons measured on one projected metre CRS."""
    if not all(math.isfinite(v) for v in (reference_m2, derived_m2, intersection_m2)):
        msg = "Nonfinite comparison areas"
        raise ValueError(msg)
    if reference_m2 <= 0 or derived_m2 <= 0 or not 0 <= intersection_m2 <= min(reference_m2, derived_m2):
        msg = "Invalid comparison areas"
        raise ValueError(msg)
    extra, missed = derived_m2 - intersection_m2, reference_m2 - intersection_m2
    union = reference_m2 + extra
    difference = 100 * ((derived_m2 - reference_m2) / reference_m2)
    if not all(math.isfinite(v) for v in (union, extra + missed, difference)):
        msg = "Nonfinite derived comparison"
        raise ValueError(msg)
    return AreaComparison(
        reference_m2,
        derived_m2,
        intersection_m2,
        union,
        extra,
        missed,
        extra + missed,
        difference,
        intersection_m2 / union,
    )


def exceeds_review_limits(comparison: AreaComparison, *, max_abs_area_difference_pct: float, min_iou: float) -> bool:
    """Explicit owner-supplied review limits, not engineering approval criteria."""
    if not math.isfinite(max_abs_area_difference_pct) or max_abs_area_difference_pct < 0:
        msg = "Invalid maximum absolute area difference"
        raise ValueError(msg)
    if not math.isfinite(min_iou) or not 0 <= min_iou <= 1:
        msg = "Invalid minimum IoU"
        raise ValueError(msg)
    return abs(comparison.area_difference_pct) > max_abs_area_difference_pct or comparison.iou < min_iou
