"""Check the three-pipe example against free-surface energy and FHWA inlet control.

Only the boundary changes. See docs/WORKFLOW_EXAMPLES.md for the independent
derivation, convergence results and physical branch-selection hold.
"""

from math import acos, pi, sin, sqrt
from pathlib import Path

import pytest
from culvert_solver.profiles.direct_step import compute_backwater_profile
from scipy.integrate import quad  # pyright: ignore[reportUnknownVariableType] - scalar overload is typed
from scipy.optimize import brentq

from examples.engineering.tuflow_to_crossing import SOURCE, assess_crossing

DIAMETER_M = 1.2
SLOPE = 0.5 / 40
TAILWATER_M = 10.6
INLET_INVERT_M = 10.0


def _section(depth_m: float, flow_m3s: float) -> tuple[float, float, float]:
    """Return squared Froude number, SI Manning friction slope and velocity head in m."""
    radius = DIAMETER_M / 2
    half_angle = acos(1 - depth_m / radius)
    area = radius**2 * (half_angle - sin(2 * half_angle) / 2)
    width = DIAMETER_M * sin(half_angle)
    hydraulic_radius = area / (DIAMETER_M * half_angle)
    velocity = flow_m3s / (3 * area)
    return (
        velocity**2 * width / (9.80665 * area),
        (0.013 * velocity / hydraulic_radius ** (2 / 3)) ** 2,
        velocity**2 / (2 * 9.80665),
    )


def _critical_depth(flow_m3s: float) -> float:
    return brentq(lambda y: _section(y, flow_m3s)[0] - 1, 0.01, 1.19)


def _reach_residual_m(depth_m: float, flow_m3s: float) -> float:
    """Integrate dx/dy to the outlet. Zero places the test section at the inlet."""

    def gradient(y: float) -> float:
        froude_squared, friction, _ = _section(y, flow_m3s)
        assert friction < SLOPE
        return (1 - froude_squared) / (SLOPE - friction)

    length, error = quad(gradient, depth_m, TAILWATER_M - 9.5, epsabs=1e-11, epsrel=1e-12)
    assert error < 1e-8
    return length - 40


def _outlet_level_m(flow_m3s: float) -> float:
    inlet_depth = brentq(_reach_residual_m, _critical_depth(flow_m3s), TAILWATER_M - 9.5, args=(flow_m3s,))
    # Square-edged concrete headwall Ke = 0.5 plus the entrance velocity head.
    return INLET_INVERT_M + inlet_depth + 1.5 * _section(inlet_depth, flow_m3s)[2]


def _inlet_level_m(flow_m3s: float) -> float:
    # FHWA HDS-5 (2012) Eq. A.1, Table A.1 chart 1 scale 1, SI conversion.
    depth = _critical_depth(flow_m3s)
    energy = depth + _section(depth, flow_m3s)[2]
    q_star = 1.811 * (flow_m3s / 3) / (pi * (DIAMETER_M / 2) ** 2 * sqrt(DIAMETER_M))
    assert q_star < 3.5
    return INLET_INVERT_M + energy + DIAMETER_M * (0.0098 * q_star**2 - 0.5 * SLOPE)


def _boundary(tmp_path: Path, flow_m3s: float) -> Path:
    path = tmp_path / SOURCE.name
    path.write_text(
        SOURCE.read_text(encoding="utf-8").replace("0.25,6,10.2", f"0.25,{flow_m3s},{TAILWATER_M}"),
        encoding="utf-8",
    )
    return path


@pytest.mark.parametrize("flow_m3s", [1.25, 1.5, 1.8])
def test_partial_outlet_headwater(tmp_path: Path, flow_m3s: float) -> None:
    result = assess_crossing(_boundary(tmp_path, flow_m3s))
    barrel = result.hydraulic_result.group_results[0].barrel_result
    assert barrel.regime.value == "outlet_control_free_surface"
    assert barrel.full_flow_length == 0
    assert "control_transition_unresolved" not in result.warning_codes
    assert result.hydraulic_result.headwater_elevation == pytest.approx(_outlet_level_m(flow_m3s), abs=1e-4, rel=0)


def test_inlet_control_on_original_event() -> None:
    result = assess_crossing(SOURCE)
    barrel = result.hydraulic_result.group_results[0].barrel_result
    assert barrel.regime.value == "inlet_control_unsubmerged"
    assert result.hydraulic_result.headwater_elevation == pytest.approx(_inlet_level_m(6), abs=1e-6, rel=0)


def test_critical_inlet_limit_preserves_transition_hold(tmp_path: Path) -> None:
    """Check both candidates without asserting either is the physical solution."""
    limit = brentq(lambda q: _reach_residual_m(_critical_depth(q), q), 1.5, 3.0)
    assert limit == pytest.approx(2.38240307, abs=1e-8, rel=0)
    lower, upper = limit - 0.005, limit + 0.005
    before = assess_crossing(_boundary(tmp_path, lower))
    after = assess_crossing(_boundary(tmp_path, upper))
    for result in (before, after):
        assert "control_transition_unresolved" in result.warning_codes

    outlet_barrel = before.hydraulic_result.group_results[0].barrel_result
    inlet_barrel = after.hydraulic_result.group_results[0].barrel_result
    assert outlet_barrel.regime.value == "outlet_control_free_surface"
    assert inlet_barrel.regime.value == "inlet_control_unsubmerged"
    assert inlet_barrel.headwater_elevation == pytest.approx(_inlet_level_m(upper), abs=1e-6, rel=0)
    # Near critical flow, compare a refined profile with quadrature separately.
    # Never use this refined value to replace the reported or flagged result.
    refined = compute_backwater_profile(outlet_barrel.barrel, lower / 3, TAILWATER_M, 0.5, num_steps=800)
    reference = _outlet_level_m(lower)
    assert refined.inlet_headwater_elevation == pytest.approx(reference, abs=1e-6, rel=0)
    assert outlet_barrel.headwater_elevation > inlet_barrel.headwater_elevation
    assert abs(refined.inlet_headwater_elevation - reference) < abs(
        compute_backwater_profile(
            outlet_barrel.barrel, lower / 3, TAILWATER_M, 0.5, num_steps=50
        ).inlet_headwater_elevation
        - reference
    )
