"""Compare critical depth for a rectangular floodway section and a free-surface box barrel.

The floodway helper takes discharge per metre of width. The barrel solver
takes total discharge through one barrel. The comparison applies only while
the critical water surface is below the soffit.
"""

from math import isclose

from culvert_solver import RectangularGeometry, calculate_critical_depth
from ryan_crossings.functions.floodway import rectangular_critical_depth


def compare_depths() -> float:
    """Return critical depth in metres above the invert for a synthetic 2 m wide section."""
    width_m, discharge_m3s = 2.0, 6.0
    depth_m = rectangular_critical_depth(discharge_m3s / width_m)
    box = calculate_critical_depth(RectangularGeometry(span=width_m, rise=4.0), discharge_m3s)
    if box.is_submerged or not isclose(box.depth, depth_m, rel_tol=1e-8):
        msg = "The free-surface rectangular section comparison does not hold."
        raise ValueError(msg)
    return depth_m


if __name__ == "__main__":
    print(f"Critical depth above invert: {compare_depths():.6f} m")
