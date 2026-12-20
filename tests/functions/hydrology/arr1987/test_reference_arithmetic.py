"""Independent fixed published-reference arithmetic, not an application calculator.

Book IV p.20 examples use rounded coefficients/factors. These tests do not
call screening methods or qualify the source method for a project catchment.
"""

from decimal import Decimal as D
from decimal import localcontext

import pytest


def test_southwest_published_example() -> None:
    with localcontext() as ctx:
        ctx.prec = 40
        a, length, slope, mar, clearing = map(D, ("9.5", "6", "38.8", "1200", "70"))
        duration = D("2.31") * a ** D(".54")
        c10 = D(".0312") * D(10) ** (D(".0043") * clearing) * (length * slope) ** D(".24")
        q2 = D("8.22e-9") * a ** D(".73") * mar ** D("2.22") * (length * slope) ** D(".28")
        q2 *= D(10) ** (D(".0064") * clearing)
        assert float(duration) == pytest.approx(7.79, abs=0.005)
        assert float(c10) == pytest.approx(0.231, abs=0.0005)
        assert float(q2) == pytest.approx(3.76, abs=0.005)
        # Linear interpolation of the 50% and 100% clearing factor rows at 70%.
        weights = D(".4")
        c_factors = [
            (D(x) + weights * (D(y) - D(x)))
            for x, y in zip((".75", ".88", "1", "1.13", "1.27"), (".81", ".91", "1", "1.10", "1.21"), strict=True)
        ]
        q_factors = [
            (D(x) + weights * (D(y) - D(x)))
            for x, y in zip(("1", "1.45", "1.85", "2.30", "3.00"), ("1", "1.28", "1.50", "1.75", "2.05"), strict=True)
        ]
        rainfall = tuple(map(D, ("6.33", "7.65", "8.64", "9.91", "11.80")))
        prm = [float(D(".278") * a * c10 * f * i) for f, i in zip(c_factors, rainfall, strict=True)]
        ifm = [float(q2 * f) for f in q_factors]
        assert prm == pytest.approx([2.97, 4.15, 5.27, 6.77, 9.00], rel=0.01)
        assert ifm == pytest.approx([3.76, 5.19, 6.43, 7.82, 9.85], rel=0.01)


def test_pilbara_published_example() -> None:
    with localcontext() as ctx:
        ctx.prec = 40
        a, length, mar = map(D, ("502.9", "46.3", "300"))
        duration = D(".56") * a ** D(".38")
        c2 = D(".307") * length ** D("-.20")
        q5 = D(".000673") * a ** D(".72") * mar ** D("1.51")
        assert float(duration) == pytest.approx(5.95, abs=0.005)
        assert float(c2) == pytest.approx(0.143, abs=0.0005)
        assert float(q5) == pytest.approx(326.2, abs=0.05)
        c_factors = tuple(map(D, ("1", "1.46", "2.21", "3.60", "5.20")))
        rainfall = tuple(map(D, ("7.30", "11.30", "14.30", "17.60", "22.70")))
        prm = [float(D(".278") * a * c2 * f * i) for f, i in zip(c_factors, rainfall, strict=True)]
        # Original p.19 calls for piecewise log-log interpolation of area and factors.
        t = (a.ln() - D(100).ln()) / (D(1000).ln() - D(100).ln())
        q_factors = [
            (D(x).ln() + t * (D(y).ln() - D(x).ln())).exp()
            for x, y in zip((".50", "1", "1.81", "3.20", "6.30"), (".48", "1", "1.94", "3.70", "7.90"), strict=True)
        ]
        ifm = [float(q5 * f) for f in q_factors]
        assert prm == pytest.approx([146, 330, 632, 1270, 2360], rel=0.01)
        assert ifm == pytest.approx([160, 326, 620, 1160, 2410], rel=0.01)


def test_arid_source_synthetic_reference_only() -> None:
    # Same synthetic 5 km², 4 km mainstream, Q10 intensity 24 mm/h as PR #11.
    # No historic site rainfall, no physical applicability or admissible range.
    with localcontext() as ctx:
        ctx.prec = 40
        duration = D(".76") * D(5) ** D(".38")
        c10 = D(".346") * D(4) ** D("-.42")
        q10 = D(".278") * D(5) * D(24) * c10
        assert float(duration) == pytest.approx(1.400948575373, abs=1e-12)
        assert float(c10) == pytest.approx(0.1932906748865, abs=1e-12)
        assert float(q10) == pytest.approx(6.448176914213, abs=1e-12)
