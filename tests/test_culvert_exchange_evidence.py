"""Independent hydraulic controls for the published crossing examples.

FHWA HDS-5 (third edition, 2012), Eq. 1.1, §3.1.4 Eqs. 3.2 to 3.4d
and Appendix C Table C.2. See docs/WORKFLOW_EXAMPLES.md for scope.
"""

from math import pi
from pathlib import Path

import pytest
from scipy.optimize import minimize_scalar

from examples.engineering.rectangular_critical_depth import compare_depths
from examples.engineering.tuflow_to_crossing import SOURCE, assess_crossing


def test_rectangular_depth_minimises_specific_energy() -> None:
    """Minimise energy directly, independently of the two closed-form paths."""

    def energy_m(depth_m: float) -> float:
        velocity_ms = 6.0 / (2.0 * depth_m)
        return depth_m + velocity_ms**2 / (2 * 9.80665)

    minimum = minimize_scalar(energy_m, bounds=(0.001, 4.0), method="bounded", options={"xatol": 1e-10})
    assert minimum.success
    depth_m = compare_depths()
    # The objective is flat to binary64 precision near its minimum.
    assert depth_m == pytest.approx(minimum.x, abs=1e-7, rel=0)
    assert energy_m(depth_m) < min(energy_m(depth_m - 0.001), energy_m(depth_m + 0.001))


@pytest.mark.parametrize(("flow_m3s", "tailwater_m"), [(3, 13.0), (6, 13.0), (9, 13.0), (6, 14.5)])
def test_drowned_crossing_energy_balance(tmp_path: Path, flow_m3s: int, tailwater_m: float) -> None:
    """Check steady full pipes, matching the first peak to its own downstream level."""
    # Both a later tied peak and the largest magnitude have different water levels.
    source = tmp_path / SOURCE.name
    source.write_text(
        "Descriptor,Time,Flow,Water Level\nLocation,Time,Culvert,Downstream\n"
        f"row,0,0,12\nrow,0.25,{flow_m3s},{tailwater_m}\nrow,0.50,-10,15\nrow,0.75,{flow_m3s},12\n",
        encoding="utf-8",
    )
    # Three identical 1.2 m pipes, square-edged headwall and quiescent receiving pool.
    # SI Manning conveyance uses the exact 2/3 exponent, not the rounded HDS-5 factor.
    area_m2 = pi * 0.6**2
    radius_m = area_m2 / (pi * 1.2)
    conveyance = 3 * area_m2 * radius_m ** (2 / 3) / 0.013
    friction_m = 40 * (flow_m3s / conveyance) ** 2
    velocity_ms = flow_m3s / (3 * area_m2)
    exit_m = velocity_ms**2 / (2 * 9.80665)
    entrance_m = 0.5 * exit_m
    expected_m = tailwater_m + entrance_m + friction_m + exit_m

    result = assess_crossing(source).hydraulic_result
    (group,) = result.group_results
    barrel = group.barrel_result
    assert barrel.regime.value == "outlet_control_full"
    assert barrel.full_flow_length == 40
    assert group.barrel_discharge == flow_m3s / 3
    assert result.tailwater_elevation == tailwater_m
    losses = barrel.outlet_control_losses
    assert losses is not None
    # Algebraically equivalent SI expressions with no profile iteration in this regime.
    assert (losses.entrance, losses.friction, losses.exit) == pytest.approx(
        (entrance_m, friction_m, exit_m), abs=1e-9, rel=0
    )
    assert result.headwater_elevation == pytest.approx(expected_m, abs=1e-9, rel=0)
