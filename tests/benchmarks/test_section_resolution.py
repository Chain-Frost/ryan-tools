"""RT23-B. Changing quadrature spacing alone cannot recover a sub-cell jet."""

from math import floor

import pytest
from shapely.geometry import LineString

from ryan_library.functions.tuflow.po_audit import AuditCriteria, prepare_section, sample_section


@pytest.mark.parametrize(
    ("face_m", "probe_m", "expected", "review"), [(5, 1, 10, True), (5, 0.25, 10, True), (1, 0.25, 20, False)]
)
def test_unresolved_high_velocity_strip(face_m: float, probe_m: float, expected: float, review: bool) -> None:
    """A 2 m strip carries 6 m/s while the remaining 8 m carries 1 m/s at unit depth."""

    def face(x: float, _y: float) -> int:
        return floor(x / face_m)

    def velocity(x: float, y: float) -> tuple[float, float, float]:
        centre = (face(x, y) + 0.5) * face_m
        return 0.0, 6.0 if 4 <= centre < 6 else 1.0, 1.0

    criteria = AuditCriteria(probe_m, 0, 1, 0)
    probes = prepare_section(LineString([(0, 0), (10, 0)]), criteria)
    snapshot = sample_section(
        probes, time_hours=1, sample=velocity, vector_units="m/s", criteria=criteria, support_id=face
    )
    assert snapshot.section.net_m3s == pytest.approx(expected)
    assert snapshot.section.needs_resolution_review(3) is review
