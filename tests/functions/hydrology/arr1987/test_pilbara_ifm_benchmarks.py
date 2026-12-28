"""Fixed reference arithmetic only; no production calculator is enabled."""

from itertools import pairwise
from math import sqrt

import pytest


@pytest.mark.parametrize(
    ("area", "mar", "expected"),
    [
        (40.5, 230, 35.61161859054429),
        (100, 300, 101.96899967376233),
        (1000, 300, 535.140917429971),
        (10000, 400, 4336.363209484632),
    ],
)
def test_index_reference(area: float, mar: float, expected: float) -> None:
    # Literal expected values independently derived with 50-digit Decimal.
    assert 0.000673 * area**0.72 * mar**1.51 == pytest.approx(expected, rel=1e-12)


@pytest.mark.parametrize(
    ("area", "factors", "expected"),
    [
        (
            100,
            (0.50, 1.0, 1.81, 3.20, 6.30),
            (50.98449983688116, 101.96899967376233, 184.5638894095098, 326.30079895603944, 642.4046979447027),
        ),
        (
            1000,
            (0.48, 1.0, 1.94, 3.70, 7.90),
            (256.86764036638607, 535.140917429971, 1038.1733798141438, 1980.0213944908926, 4227.6132476967705),
        ),
    ],
)
def test_published_factor_nodes(area: float, factors: tuple[float, ...], expected: tuple[float, ...]) -> None:
    q5 = 0.000673 * area**0.72 * 300**1.51
    flows = tuple(q5 * f for f in factors)
    assert flows == pytest.approx(expected, rel=1e-12)
    assert flows[1] == q5
    assert all(a < b for a, b in pairwise(flows))


def test_geometric_midpoint_reference() -> None:
    # At the geometric midpoint of adjacent area nodes the factor is their geometric mean.
    area = sqrt(100 * 1000)
    q5 = 0.000673 * area**0.72 * 300**1.51
    factors = tuple(
        sqrt(lo * hi) for lo, hi in zip((0.50, 1.0, 1.81, 3.20, 6.30), (0.48, 1.0, 1.94, 3.70, 7.90), strict=True)
    )
    assert tuple(q5 * f for f in factors) == pytest.approx(
        (114.43892767917768, 233.5974829377097, 437.7320148902918, 803.7926119170477, 1647.980161110463),
        rel=1e-12,
    )
