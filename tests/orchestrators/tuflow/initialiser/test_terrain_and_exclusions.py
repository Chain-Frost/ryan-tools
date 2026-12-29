"""Regression tests for exclusions in a synthetic TUFLOW initialiser domain."""

import numpy as np
import pytest
from rasterio.transform import from_origin
from shapely.geometry import Polygon, box
from shapely.geometry.base import BaseGeometry
from shapely.ops import unary_union

from ryan_library.orchestrators.tuflow.initialiser.geometry import Domain, detailed_analysis_cells, make_domain


def _domain(exclusion: BaseGeometry | None = None) -> Domain:
    directions = np.zeros((12, 12), dtype=np.int16)
    directions[3:8, 6] = 6  # downstream to the AOI, entirely within source DEM
    return make_domain(
        directions,
        aoi=box(6.2, 3.2, 6.8, 3.8),
        transform=from_origin(0, 12, 1, 1),
        raster_bounds=(0, 0, 12, 12),
        buffer_m=0.25,
        exclusions=exclusion,
    )


def test_exclusions_remove_only_upstream_area_without_changing_full_catchment() -> None:
    complete = _domain()
    cropped = _domain(box(6.1, 6.1, 6.9, 6.9))
    assert cropped.contributing.equals(complete.contributing)
    assert cropped.excluded_area is not None
    assert cropped.excluded_area.area > 0
    assert cropped.active.area == pytest.approx(complete.active.area - cropped.excluded_area.area)
    assert cropped.active.intersection(cropped.excluded_area).area == pytest.approx(0)
    assert cropped.location.covers(cropped.active)


def test_exclusions_must_not_remove_aoi_buffer() -> None:
    with pytest.raises(ValueError, match="buffer"):
        _domain(box(6.1, 3.1, 6.9, 3.9))


def test_exclusions_outside_upstream_area_rejected() -> None:
    with pytest.raises(ValueError, match="do not intersect"):
        _domain(box(1.2, 1.2, 1.8, 1.8))


def test_default_detailed_analysis_omits_excluded_cells() -> None:
    domain = _domain(box(6.1, 6.1, 6.9, 6.9))
    transform = from_origin(0, 12, 1, 1)
    default_cells = detailed_analysis_cells(domain, transform=transform)
    full_cells = detailed_analysis_cells(domain, transform=transform, analyse_exclusions=True)
    assert np.array_equal(full_cells, domain.contributing_cells)
    assert np.all(~default_cells | full_cells)
    assert np.count_nonzero(default_cells) < np.count_nonzero(full_cells)
    assert full_cells[5, 6]
    assert not default_cells[5, 6]
    assert domain.excluded_area is not None
    assert domain.active.intersection(domain.excluded_area).area == pytest.approx(0)
    # Detailed analysis preference does NOT change domain delineation.
    assert domain.contributing.equals(_domain().contributing)


def test_no_exclusions_analysis_switch_is_noop() -> None:
    domain = _domain()
    transform = from_origin(0, 12, 1, 1)
    default = detailed_analysis_cells(domain, transform=transform)
    explicit = detailed_analysis_cells(domain, transform=transform, analyse_exclusions=True)
    assert np.array_equal(default, explicit)


def test_exclusion_polygon_hole_preserves_an_active_island() -> None:
    outer = [(6.0, 6.0), (7.0, 6.0), (7.0, 7.0), (6.0, 7.0)]
    hole = [(6.25, 6.25), (6.75, 6.25), (6.75, 6.75), (6.25, 6.75)]
    clipped = _domain(Polygon(outer, holes=[hole]))
    base = _domain()
    assert clipped.excluded_area is not None
    assert clipped.contributing.equals(base.contributing)
    assert clipped.active.covers(box(6.3, 6.3, 6.7, 6.7))
    assert clipped.active.area == pytest.approx(base.active.area - clipped.excluded_area.area)


def test_overlapping_exclusions_are_union_subtracted_once() -> None:
    boxes = [box(6.1, 6.1, 6.7, 6.9), box(6.3, 6.3, 6.9, 6.95)]
    combined = unary_union(boxes)
    domain = _domain(combined)
    base = _domain()
    assert domain.excluded_area is not None
    assert domain.excluded_area.area < sum(item.area for item in boxes)
    assert base.active.area - domain.active.area == pytest.approx(domain.excluded_area.area)
    assert domain.active.intersection(domain.excluded_area).area == pytest.approx(0)
