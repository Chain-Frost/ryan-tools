"""Independent projection-scale angular sweep for hydraulic PO geometry."""

from math import cos, radians, sin

import pytest
from shapely.affinity import rotate
from shapely.geometry import Point, box

from ryan_library.functions.tuflow.po_placement import SamplingCriteria, place_section


def test_rotated_po_through_projected_site() -> None:
    """A 20 m wide channel flows north before rotation. Rotate banks and flow independently."""
    x, y = 500000, 7000000
    criteria = SamplingCriteria(5, 2, 2, 0.01, 0.01, 0.9, 0.95, 4, 5, 0.00001)
    for angle in range(360):
        east, north = -sin(radians(angle)), cos(radians(angle))
        polygon = rotate(box(x - 10, y - 30, x + 10, y + 30), angle, origin=(x, y))
        section = place_section(
            polygon,
            Point(x, y),
            polygon_only=False,
            criteria=criteria,
            sample=lambda _x, _y, e=east, n=north: (e, n, 1.0),
            support_id=lambda a, b: round(a - x) * 100 + round(b - y),
        )
        assert section.line is not None, (angle, section.reason)
        # Independently rotate the upstream observer's west and east bank points.
        left, right = section.line.coords
        assert left == pytest.approx((x - 10 * north, y + 10 * east), rel=0, abs=1e-6)
        assert right == pytest.approx((x + 10 * north, y - 10 * east), rel=0, abs=1e-6)
