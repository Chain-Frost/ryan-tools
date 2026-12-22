"""Analytical controls for experimental PO screening and section comparisons."""

from dataclasses import replace

import pytest
from shapely.geometry import LineString

from ryan_library.functions.tuflow.po_audit import (
    AuditCriteria,
    AuditSnapshot,
    AuditSummary,
    prepare_section,
    sample_section,
    summarize_section,
)
from ryan_library.functions.tuflow.po_placement import VectorSample
from ryan_library.functions.tuflow.po_section_trials import (
    SectionVariant,
    centreline_stations,
    compare_transects,
    nearby_transects,
)

_LINE = LineString([(0, 0), (6, 0)])
_CRITERIA = AuditCriteria(max_step_m=1, min_depth_m=0.1, min_coverage=1, significant_flow_m3s=0.5, bypass_extension_m=2)


def _uniform(north: float, time: float = 0) -> AuditSnapshot:
    return sample_section(
        prepare_section(_LINE, _CRITERIA),
        time_hours=time,
        sample=lambda _x, _y: (0, north, 3),
        vector_units="m/s",
        criteria=_CRITERIA,
    )


def test_velocity_depth_signed_flow_and_ordered_temporal_activity() -> None:
    first, second, third = _uniform(2), _uniform(-4, 1), _uniform(4, 2)
    audit = summarize_section([third, first, second], _CRITERIA)
    assert first.section.net_m3s == pytest.approx(36)
    assert second.section.negative_m3s == pytest.approx(-72)
    assert second.before_start is not None
    assert second.before_start.net_m3s == pytest.approx(-24)
    assert audit.representative is second
    assert audit.positive_times == (0, 2)
    assert audit.negative_times == (1,)
    assert audit.sign_change_observations == ((0, 1), (1, 2))
    assert "off_end_normal_flow_review_bypass" in audit.warnings
    assert "observed_temporal_flow_reversal" in audit.warnings


def test_curved_line_uses_segment_normal_and_does_not_multiply_unit_flow_by_depth() -> None:
    line = LineString([(0, 0), (4, 0), (4, 5)])
    result = sample_section(
        prepare_section(line, _CRITERIA),
        time_hours=0,
        sample=lambda _x, _y: (2, 3, 20),
        vector_units="m^2/s",
        criteria=_CRITERIA,
    )
    assert result.section.positive_m3s == pytest.approx(12)
    assert result.section.negative_m3s == pytest.approx(-10)
    assert result.section.gross_m3s == pytest.approx(22)
    assert result.section.net_m3s == pytest.approx(2)


def test_separated_wet_paths_opposing_signs_and_nonduplicated_faces() -> None:
    def hydraulic(x: float, _y: float) -> VectorSample:
        if 2 <= x <= 4:
            return 0, 0, 0
        return 0, 2 if x < 2 else -2, 1

    result = sample_section(
        prepare_section(_LINE, _CRITERIA),
        time_hours=0,
        sample=hydraulic,
        vector_units="m^2/s",
        criteria=_CRITERIA,
        support_id=lambda x, _y: int(x // 2),
    )
    assert result.section.wet_runs == 2
    assert result.section.separated_by_dry
    assert result.section.wet_faces == 2
    assert result.section.valid_faces == 3
    assert result.section.needs_resolution_review(3) is True
    assert result.section.needs_resolution_review(2) is False
    with pytest.raises(ValueError, match="positive integer"):
        result.section.needs_resolution_review(0)
    assert replace(result.section, valid_length_m=5).needs_resolution_review(2) is None
    assert replace(result.section, wet_faces=0).needs_resolution_review(2) is None
    assert replace(result.section, wet_faces=None).needs_resolution_review(2) is None
    assert result.section.net_m3s == 0
    audit = summarize_section([result], _CRITERIA)
    assert "separated_wet_paths" in audit.warnings
    assert "opposing_normal_flow" in audit.warnings
    assert not audit.sign_change_observations


def test_missing_probes_exclude_snapshot_from_representative_selection() -> None:
    missing = sample_section(
        prepare_section(_LINE, _CRITERIA),
        time_hours=1,
        sample=lambda x, _y: None if 2 <= x < 4 else (0, -99, 1),
        vector_units="m^2/s",
        criteria=_CRITERIA,
    )
    assert missing.section.coverage == pytest.approx(2 / 3)
    assert not missing.section.separated_by_dry
    audit = summarize_section([missing, _uniform(1)], _CRITERIA)
    assert audit.representative is not None
    assert audit.representative.time_hours == 0
    assert not audit.negative_times
    assert summarize_section([missing], _CRITERIA).status == "unresolved"


def test_centreline_stations_and_transect_sensitivity_use_same_governing_time() -> None:
    centreline = LineString([(0, 0), (10, 0), (10, 10)])
    stations = centreline_stations(centreline, [0, 14, 7])
    assert [(station.chainage_m, station.point.x, station.point.y) for station in stations] == [
        (0, 0, 0),
        (7, 7, 0),
        (14, 10, 4),
    ]
    criteria = replace(_CRITERIA, bypass_extension_m=0)
    variants = nearby_transects(_LINE, offsets_m=[1, 0], rotations_deg=[0, 60])
    audit_trials: list[tuple[SectionVariant, AuditSummary]] = []
    for variant in variants:
        probes = prepare_section(variant.line, criteria)
        first = sample_section(
            probes,
            time_hours=0,
            sample=lambda _x, y: (0, 3 + y, 1),
            vector_units="m^2/s",
            criteria=criteria,
        )
        second = sample_section(
            probes,
            time_hours=1,
            sample=lambda _x, y: (0, 2 + 3 * y, 1),
            vector_units="m^2/s",
            criteria=criteria,
        )
        audit_trials.append((variant, summarize_section([first, second], criteria)))
    compared = compare_transects(audit_trials)
    assert [(result.variant.offset_m, result.variant.rotation_deg) for result in compared[:2]] == [(0, 0), (1, 0)]
    displaced = compared[1]
    assert displaced.representative_net_change_m3s == pytest.approx(6)
    assert displaced.audit.representative is not None
    assert displaced.audit.representative.time_hours == 1


def test_validate_probe_limits_and_chainage() -> None:
    with pytest.raises(ValueError, match="probe limit"):
        prepare_section(_LINE, replace(_CRITERIA, max_probes=6))
    with pytest.raises(ValueError, match="valid, simple, open"):
        prepare_section(LineString([(0, 0), (1, 1), (1, 0), (0, 1)]), _CRITERIA)
    with pytest.raises(ValueError, match="chainages"):
        centreline_stations(_LINE, [1.0, 7.0])
    with pytest.raises(ValueError, match="rotation angles"):
        nearby_transects(_LINE, offsets_m=[], rotations_deg=[90])
