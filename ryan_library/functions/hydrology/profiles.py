"""Stream-profile calculations and simple D8 reach extraction."""

from typing import SupportsFloat, cast

import numpy as np
from numpy.typing import NDArray

from .d8 import incoming, next_cell


def equal_area_slope(distances_m: NDArray[np.floating], elevations_m: NDArray[np.floating]) -> float:
    """Calculate signed equal-area slope relative to the outlet datum.

    Parameters
    ----------
    distances_m : ndarray
        One-dimensional distances in metres, increasing upstream from zero.
    elevations_m : ndarray
        Elevations in metres at the same stations, outlet first.

    Returns
    -------
    float
        Dimensionless rise per unit run. A negative value indicates a net
        profile area below the outlet elevation.

    Raises
    ------
    ValueError
        If there are fewer than two finite pairs, the shapes disagree,
        the arrays are not vectors or the distance sequence is invalid.

    Notes
    -----
    Integrate elevation above the outlet by the trapezoidal rule and
    divide twice that signed area by the squared profile length.

    Examples
    --------
    >>> import numpy as np
    >>> equal_area_slope(np.array([0., 100.]), np.array([15., 17.]))
    0.02
    """
    x = np.asarray(distances_m, dtype=np.float64)
    z = np.asarray(elevations_m, dtype=np.float64)
    if x.ndim != 1 or z.ndim != 1 or len(x) < 2 or x.shape != z.shape:
        msg = "Profile requires at least two paired distances/elevations"
        raise ValueError(msg)
    if not (np.all(np.isfinite(x)) and np.all(np.isfinite(z))):
        msg = "Non-finite stream profile data"
        raise ValueError(msg)
    if not np.isclose(x[0], 0.0) or not np.all(np.diff(x) > 0):
        msg = "Profile distances must start at zero and increase upstream"
        raise ValueError(msg)
    length = float(x[-1])
    area = float(cast("SupportsFloat", np.trapezoid(z - z[0], x)))
    return 2.0 * area / (length * length)


def stream_reaches(directions: NDArray[np.integer], stream: NDArray[np.bool_]) -> list[list[tuple[int, int]]]:
    """Split a D8 stream network at sources, confluences and ends.

    Parameters
    ----------
    directions : ndarray
        Two-dimensional GRASS drainage direction codes.
    stream : ndarray
        Aligned Boolean mask marking stream cells with True.

    Returns
    -------
    list of list of tuple
        Upstream-first (row, column) paths containing at least two cells.
        Incoming and outgoing reaches share their junction cell.

    Raises
    ------
    ValueError
        If shapes disagree or a traversed path revisits a cell.

    Notes
    -----
    Tracing starts only at cells with zero or multiple stream inflows.
    An isolated cycle with one inflow per cell therefore has no start.
    """
    if directions.shape != stream.shape:
        msg = "Direction and stream arrays must match"
        raise ValueError(msg)
    degree: dict[tuple[int, int], int] = {}
    for r, c in zip(*np.nonzero(stream), strict=True):
        key = int(r), int(c)
        degree[key] = sum(bool(stream[n]) for n in incoming(directions, *key))
    reaches: list[list[tuple[int, int]]] = []
    for start, count in degree.items():
        if count == 1:
            continue
        at = start
        path = [at]
        seen = {at}
        while True:
            downstream = next_cell(directions, *at)
            if downstream is None or not stream[downstream]:
                break
            if downstream in seen:
                msg = "D8 stream cycle detected"
                raise ValueError(msg)
            path.append(downstream)
            seen.add(downstream)
            at = downstream
            if degree.get(at, 0) != 1:
                break
        if len(path) >= 2:
            reaches.append(path)
    return reaches
