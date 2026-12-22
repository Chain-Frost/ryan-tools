"""Analytical geometry controls for coarse-result TUFLOW PO placement."""

from dataclasses import replace

import pytest
from shapely.geometry import MultiPolygon, Point, Polygon, box

from ryan_library.functions.tuflow.po_placement import SamplingCriteria, VectorSample, place_section

CRITERIA = SamplingCriteria(6, 2, 2, 0.1, 0.01, 0.8, 0.8, 2, 2, 0.001)


def _cell(x: float, y: float) -> int:
    return hash((x, y))


def _north(_x: float, _y: float) -> VectorSample:
    return (0, 1, 1)


@pytest.mark.parametrize(
    ("vector", "start", "end", "bearing"),
    [
        ((0, 4, 1), (-10, 0), (10, 0), 0),
        ((4, 0, 1), (0, 10), (0, -10), 90),
        ((3, 4, 1), (-10, 7.5), (10, -7.5), 36.8698976458),
        ((0, -4, 1), (10, 0), (-10, 0), 180),
        ((-4, 0, 1), (0, -10), (0, 10), 270),
    ],
)
def test_cardinal_oblique_and_reverse_orientation(
    vector: VectorSample, start: tuple[float, float], end: tuple[float, float], bearing: float
) -> None:
    section = place_section(
        box(-10, -10, 10, 10),
        None,
        polygon_only=True,
        criteria=CRITERIA,
        sample=lambda _x, _y: vector,
        support_id=_cell,
    )
    assert section.outcome == "accepted"
    assert section.line is not None
    assert section.line.coords[0] == pytest.approx(start)
    assert section.line.coords[1] == pytest.approx(end)
    assert section.bearing_deg == pytest.approx(bearing)
    assert section.perpendicular_dot == pytest.approx(0)
    assert section.orientation_dot == pytest.approx(1)


def test_opposing_or_repeated_samples_do_not_resolve_direction() -> None:
    def opposing(x: float, y: float) -> VectorSample:
        if (x, y) == (0, 0):
            return 0, 1, 1
        if (x, y) == (2, 0):
            return 0, -1, 1
        return 0, 0, 1

    site = box(-10, -10, 10, 10)
    contradicting = place_section(
        site, Point(0, 0), polygon_only=False, criteria=CRITERIA, sample=opposing, support_id=_cell
    )
    assert contradicting.reason == "low_directional_coherence_or_reversing_flow"
    assert contradicting.support.coherence == 0
    repeated = place_section(
        site, Point(0, 0), polygon_only=False, criteria=CRITERIA, sample=_north, support_id=lambda _x, _y: 5
    )
    assert repeated.reason == "insufficient_distinct_vector_samples"
    assert repeated.support.contributing == 1
    assert repeated.support.coverage == 1


@pytest.mark.parametrize(
    ("anchor_value", "reason"),
    [
        (None, "station_missing_hydraulic_data"),
        ((float("nan"), 1, 1), "station_missing_hydraulic_data"),
        ((0, 1, 0), "station_dry_or_below_wet_depth"),
        ((0, 0, 1), "station_vector_below_minimum"),
    ],
)
def test_dry_weak_or_missing_anchor_is_retained_without_relocation(
    anchor_value: VectorSample | None, reason: str
) -> None:
    result = place_section(
        box(-10, -10, 10, 10),
        Point(0, 0),
        polygon_only=False,
        criteria=CRITERIA,
        sample=lambda x, y: _north(x, y) if x or y else anchor_value,
        support_id=_cell,
    )
    assert result.reason == reason
    assert result.anchor == Point(0, 0)
    assert result.line is None


def test_concave_multipart_and_holed_crossings() -> None:
    concave = Polygon([(-12, -12), (12, -12), (12, 12), (3, 12), (3, -4), (-3, -4), (-3, 12), (-12, 12)])
    automatic = place_section(concave, None, polygon_only=True, criteria=CRITERIA, sample=_north, support_id=_cell)
    assert automatic.anchor is not None
    assert concave.contains(automatic.anchor)
    crossing = place_section(
        concave, Point(-7, 3), polygon_only=False, criteria=CRITERIA, sample=_north, support_id=_cell
    )
    assert crossing.outcome == "review_required"
    assert "disconnected_transect_parts_review_bypass" in crossing.warnings
    assert crossing.line is not None
    assert list(crossing.line.coords) == [(-12, 3), (-3, 3)]

    holed = Polygon(box(-12, -12, 12, 12).exterior.coords, [box(-2, -2, 2, 2).exterior.coords])
    result = place_section(holed, Point(-6, 0), polygon_only=False, criteria=CRITERIA, sample=_north, support_id=_cell)
    assert result.reason == "crossing_endpoint_hole_or_interior"
    assert result.line is None

    multipart = MultiPolygon([box(-10, -10, 10, 10), box(20, -10, 40, 10)])
    no_station = place_section(multipart, None, polygon_only=True, criteria=CRITERIA, sample=_north, support_id=_cell)
    assert no_station.reason == "multipart_site_requires_explicit_station"
    selected = place_section(
        multipart, Point(0, 0), polygon_only=False, criteria=CRITERIA, sample=_north, support_id=_cell
    )
    assert selected.outcome == "review_required"
    assert "multipart_extent_review_bypass" in selected.warnings


def test_missing_crossing_coverage_separated_paths_end_caps_and_narrow_review() -> None:
    missing = place_section(
        box(-12, -16, 12, 16),
        Point(0, 0),
        polygon_only=False,
        criteria=CRITERIA,
        sample=lambda x, y: _north(x, y) if x <= 8 else None,
        support_id=_cell,
    )
    assert missing.outcome == "review_required"
    assert "incomplete_crossing_hydraulic_coverage" in missing.warnings
    assert missing.crossing_valid < missing.crossing_positions

    split = place_section(
        box(-12, -16, 12, 16),
        Point(0, 0),
        polygon_only=False,
        criteria=CRITERIA,
        sample=lambda x, y: (0, 1, 0) if 4 < x < 8 else _north(x, y),
        support_id=_cell,
    )
    assert "separated_wet_paths_review_bypass" in split.warnings
    assert split.crossing_wet < split.crossing_valid

    end_caps = place_section(
        box(-30, -4, 30, 4),
        Point(0, 0),
        polygon_only=False,
        criteria=CRITERIA,
        sample=_north,
        support_id=_cell,
    )
    assert "crossing_wider_than_site_downstream_extent_review_end_caps" in end_caps.warnings

    narrow = place_section(
        box(-1, -12, 1, 12),
        Point(0, 0),
        polygon_only=False,
        criteria=replace(CRITERIA, min_crossing_cells=3),
        sample=_north,
        support_id=_cell,
    )
    assert "under_resolved_crossing" in narrow.warnings


def test_crossing_direction_checks_outside_station_neighbourhood() -> None:
    def mixed(x: float, _y: float) -> VectorSample:
        if x < -10:
            return 0, -3, 1
        if x > 10:
            return 1, 0, 1
        return 0, 1, 1

    result = place_section(
        box(-20, -24, 20, 24), Point(0, 0), polygon_only=False, criteria=CRITERIA, sample=mixed, support_id=_cell
    )
    assert result.support.coherence == pytest.approx(1)
    assert result.line is not None
    assert result.outcome == "review_required"
    assert result.warnings == (
        "reversing_flow_across_crossing",
        "oblique_flow_across_crossing",
        "opposing_flow_cancellation_across_crossing",
    )
    assert result.crossing_positions == result.crossing_directional == 40
    assert result.crossing_reverse == result.crossing_oblique == 10
    # Twenty unit downstream projections oppose ten projections of -3.
    assert result.crossing_net_normal_fraction == pytest.approx(-0.2)


def test_crossing_flags_sparse_missing_weak_and_near_bank_dry_support() -> None:
    def incomplete(x: float, _y: float) -> VectorSample | None:
        if 13 < x < 14:
            return None
        if x > 19:
            return 0, 1, 0
        if x < -19:
            return 0, 0, 1
        return 0, 1, 1

    result = place_section(
        box(-20, -24, 20, 24),
        Point(0, 0),
        polygon_only=False,
        criteria=replace(CRITERIA, spacing_m=4),
        sample=incomplete,
        support_id=lambda x, y: int(x // 2) + 100 * int(y // 2),
    )
    assert result.support.coverage == 1
    assert result.outcome == "review_required"
    assert result.warnings == (
        "incomplete_crossing_hydraulic_coverage",
        "dry_near_crossing_bank",
        "weak_directional_support_across_crossing",
    )
    assert (result.crossing_positions, result.crossing_valid, result.crossing_wet, result.crossing_directional) == (
        40,
        39,
        38,
        37,
    )
    assert result.crossing_cells == result.crossing_wet_cells == 20
    assert result.crossing_net_normal_fraction == pytest.approx(1)


def test_nearby_and_overlapping_sites_and_off_site_station() -> None:
    site = box(-10, -10, 10, 10)
    adjacent = place_section(
        site,
        Point(0, 0),
        polygon_only=False,
        criteria=CRITERIA,
        sample=_north,
        support_id=_cell,
        nearby_extents=[box(11, -3, 18, 3)],
    )
    assert "nearby_channel_junction_or_bypass_review" in adjacent.warnings

    overlap = place_section(
        site,
        Point(0, 0),
        polygon_only=False,
        criteria=CRITERIA,
        sample=_north,
        support_id=_cell,
        nearby_extents=[box(9, -3, 18, 3)],
    )
    assert overlap.reason == "overlapping_reporting_extents"
    off_site = place_section(site, Point(11, 0), polygon_only=False, criteria=CRITERIA, sample=_north, support_id=_cell)
    assert off_site.anchor == Point(11, 0)
    assert off_site.reason == "station_outside_or_on_site_boundary"
    invalid = place_section(
        Polygon([(0, 0), (2, 2), (0, 2), (2, 0)]),
        Point(1, 1),
        polygon_only=False,
        criteria=CRITERIA,
        sample=_north,
        support_id=_cell,
    )
    assert invalid.reason == "invalid_site_polygon"


def test_one_crossing_cell_requires_review_even_with_multiple_cells_along_flow() -> None:
    def coarse_cell(_x: float, y: float) -> int:
        return 0 if abs(y) < 1 else (1 if y > 0 else 2)

    result = place_section(
        box(-50, -100, 50, 100),
        Point(0, 0),
        polygon_only=False,
        criteria=replace(CRITERIA, radius_m=20, spacing_m=10, cell_size_m=10),
        sample=_north,
        support_id=coarse_cell,
    )
    assert result.support.contributing == 3
    assert result.crossing_cells == result.crossing_wet_cells == 1
    assert result.outcome == "review_required"
    assert "under_resolved_wet_crossing_cells" in result.warnings
