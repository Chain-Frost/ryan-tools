"""Bounded feasibility experiments. These are constructed controls, not design defaults."""

from importlib import import_module
from itertools import pairwise
from math import fsum

import numpy as np
import pytest
from numpy.typing import NDArray

from ryan_library.functions.hydrology.closure_intervals import calculate_closure_intervals
from ryan_library.functions.hydrology.rainfall_loss_screening import LossSpec, rainfall_excess_increments
from ryan_library.functions.hydrology.road_profile import road_sags


def test_moving_rain_and_transfer_loss() -> None:
    """EXP-12/18. Two 1 km² cells. A 10 km translation at 20 km/h adds one 30 min bin."""
    routing = import_module("pyrorb.reach_routing")
    excess = rainfall_excess_increments([(5, 30), (10, 30), (5, 30)], LossSpec(5, continuing_loss_mm_per_hour=2))
    assert excess == (0, 9, 4)
    field = np.array([(*excess, 0), (0, *excess)])
    np.testing.assert_array_equal(field.sum(axis=1), [13, 13])
    assert float(field.sum(axis=0).max()) == 13
    means = tuple(float(v) * 1000 / 1800 for v in field.sum(axis=0))
    forcing = routing.ConservativeFlow((0.0, *means), means)
    routed, _ = routing.route_conservative_reach(forcing, coefficient_k=1, exponent_m=1, time_step_hours=0.5)
    delivered = fsum(routed.interval_means_m3_s) * 1800
    stored = routing.storage_volume(routed.samples_m3_s[-1], coefficient_k=1, exponent_m=1)
    assert delivered + stored == pytest.approx(26000)
    # Deliberately truncate the hydraulic import, retaining the actual deleted flux.
    received = fsum(routed.interval_means_m3_s[:-1]) * 1800
    assert delivered - received == pytest.approx(1800 * routed.interval_means_m3_s[-1])
    assert delivered - received > 0


def test_road_network_and_immunity_control() -> None:
    """EXP-11/21. At the second threshold both routes close. Use the existing interval engine."""
    graph = import_module("scipy.sparse.csgraph")
    # Four road stations, two AEPs, all samples known.
    levels = np.array([[8.0, 8.0, 7.0, 8.0], [9.0, 9.0, 9.0, 9.0]])
    crest = np.array([10.0, 7.0, 8.0, 10.0])
    wet = levels > crest
    first = [next((p for p, row in zip((10, 1), wet, strict=True) if row[i]), None) for i in range(4)]
    assert first == [None, 10, 1, None]
    direct = calculate_closure_intervals([0, 1, 2, 3], [0, 2, 2, 0], 1, max_gap_hours=1)
    detour = calculate_closure_intervals([0, 1, 2, 3], [0, 0, 2, 0], 1, max_gap_hours=1)
    edges = sorted({t for series in (direct, detour) for s in series.intervals for t in (s.start_hours, s.end_hours)})
    isolation_h = 0.0
    for start, end in pairwise([0.0, *edges, 3.0]):
        mid = (start + end) / 2
        a, b = [any(s.start_hours < mid < s.end_hours for s in series.intervals) for series in (direct, detour)]
        network = np.array([[0, 0 if a else 2, 4], [0, 0, 0], [0, 0 if b else 3, 0]])
        distance = float(graph.shortest_path(network, directed=True)[0, 1])
        assert distance == (np.inf if b else 7 if a else 2)
        if not np.isfinite(distance):
            isolation_h += end - start
    assert isolation_h == 1


def test_storage_spill_and_aggregation_counterexample() -> None:
    """EXP-16/17. A one-cell crest separates two bowls. The span has one 4 m saddle."""
    ndimage = import_module("scipy.ndimage")
    terrain = np.zeros((6, 9))
    terrain[:, 4] = 6
    terrain[2, 4] = 4

    def spill(data: NDArray[np.float64]) -> float:
        for stage in np.unique(data):
            labels, _ = ndimage.label(data <= stage)
            if labels[0, 0] and labels[0, 0] == labels[0, -1]:
                return float(stage)
        msg = "Disconnected fixture"
        raise AssertionError(msg)

    assert spill(terrain) == 4
    blocks = terrain.reshape(2, 3, 3, 3)
    assert spill(blocks.mean(axis=(1, 3))) == pytest.approx(16 / 9)
    assert spill(blocks.max(axis=(1, 3))) == 6
    assert spill(blocks.min(axis=(1, 3))) == 0


def test_sag_alone_cannot_identify_structure_or_control() -> None:
    """EXP-15/19. A buried barrel leaves the same surface profile as an unpierced road."""
    road = np.array([5.0, 4.0, 3.0, 4.0, 5.0])
    (sag,) = road_sags(road)
    assert sag.first_station == 2
    # An interior low and a near-bank level difference are observations only.
    # Here the head difference flags a ponded road even without a culvert.
    heads = np.array([[4.0, 2.0], [4.0, 2.0], [2.0, 2.0]])
    flagged = np.flatnonzero(heads[:, 0] - heads[:, 1] > 1)
    actual_barrels = {0, 2}
    assert set(flagged) - actual_barrels == {1}
    assert actual_barrels - set(flagged) == {2}


def test_linear_storage_search_against_exact_step() -> None:
    """EXP-22. Bounding linear storage screen only. No fixed outlet or basin geometry design."""
    routing = import_module("pyrorb.reach_routing")
    duration = 1.0
    steps = 120
    forcing = routing.ConservativeFlow((0.0,) + (10.0,) * steps, (10.0,) * steps)
    feasible: list[float] = []
    for coefficient in (0.5, 1.0, 2.0, 4.0):
        routed, _ = routing.route_conservative_reach(
            forcing, coefficient_k=coefficient, exponent_m=1, time_step_hours=duration / steps
        )
        expected = 10 * (1 - np.exp(-duration / coefficient))
        assert routed.samples_m3_s[-1] == pytest.approx(expected, abs=0.0001)
        if max(routed.samples_m3_s) <= 4:
            feasible.append(coefficient)
    assert feasible == [2.0, 4.0]
