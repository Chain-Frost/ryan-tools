"""D8 routing utilities, using the GRASS r.watershed direction convention.

Codes run counter-clockwise from NE (1) to E (8). Negative codes
identify outgoing raster-boundary drainage; 0 is a sink/depression.
"""

from collections import deque

import numpy as np
from numpy.typing import NDArray

# (row step, column step), from a cell to its downstream neighbour.
OFFSETS: dict[int, tuple[int, int]] = {
    1: (-1, 1),
    2: (-1, 0),
    3: (-1, -1),
    4: (0, -1),
    5: (1, -1),
    6: (1, 0),
    7: (1, 1),
    8: (0, 1),
}


def _check(directions: NDArray[np.integer], seeds: NDArray[np.bool_]) -> None:
    if directions.ndim != 2 or seeds.ndim != 2 or directions.shape != seeds.shape:
        msg = "D8 raster and AOI raster must be same-shape 2D arrays"
        raise ValueError(msg)
    if not np.issubdtype(directions.dtype, np.integer):
        msg = "D8 flow directions must be integers"
        raise TypeError(msg)
    if np.any(directions > 8) or np.any(directions < -8):
        msg = "Invalid GRASS D8 flow direction, expected -8..8"
        raise ValueError(msg)
    if not bool(np.any(seeds)):
        msg = "AOI raster has no selected cells"
        raise ValueError(msg)


def _check_valid_cells(
    directions: NDArray[np.integer],
    aoi: NDArray[np.bool_],
    valid_cells: NDArray[np.bool_] | None,
) -> None:
    """Distinguish unknown D8 data from genuine flow sinks."""
    if valid_cells is None:
        return
    if valid_cells.shape != directions.shape:
        msg = "D8 validity mask must match the direction grid"
        raise ValueError(msg)
    if np.any(aoi & ~valid_cells):
        msg = "AOI intersects NoData/unknown flow directions"
        raise ValueError(msg)


def _check_unknown_upstream_boundary(visited: NDArray[np.bool_], valid_cells: NDArray[np.bool_] | None) -> None:
    """Fail where a NoData pixel could be an omitted upstream contributor."""
    if valid_cells is None:
        return
    height, width = valid_cells.shape
    for row, col in zip(*np.nonzero(visited), strict=True):
        for dr, dc in OFFSETS.values():
            nr, nc = int(row) + dr, int(col) + dc
            if 0 <= nr < height and 0 <= nc < width and not valid_cells[nr, nc]:
                msg = "Contributing catchment borders NoData/unknown D8 terrain; supply complete DEM"
                raise ValueError(msg)


def next_cell(directions: NDArray[np.integer], row: int, col: int) -> tuple[int, int] | None:
    """Follow one D8 step from a valid cell.

    Parameters
    ----------
    directions : numpy.ndarray
        Two-dimensional GRASS D8 integer grid. Rows increase southwards.
    row : int
        Zero-based row of the cell.
    col : int
        Zero-based column of the cell.

    Returns
    -------
    tuple of int or None
        Downstream row and column, or None for a sink, outgoing code or
        step beyond the raster edge.
    """
    direction = int(directions[row, col])
    if direction <= 0:
        return None
    dr, dc = OFFSETS[direction]
    nr, nc = row + dr, col + dc
    if not (0 <= nr < directions.shape[0] and 0 <= nc < directions.shape[1]):
        return None
    return nr, nc


def incoming(directions: NDArray[np.integer], row: int, col: int) -> list[tuple[int, int]]:
    """Find the direct upstream neighbours of a grid cell.

    Parameters
    ----------
    directions : numpy.ndarray
        Two-dimensional GRASS D8 integer grid. Rows increase southwards.
    row : int
        Zero-based row of the cell.
    col : int
        Zero-based column of the cell.

    Returns
    -------
    list of tuple of int
        In-grid row and column pairs whose positive code drains to the cell,
        in direction-code order.
    """
    height, width = directions.shape
    result: list[tuple[int, int]] = []
    for direction, (dr, dc) in OFFSETS.items():
        ur, uc = row - dr, col - dc
        if 0 <= ur < height and 0 <= uc < width and int(directions[ur, uc]) == direction:
            result.append((ur, uc))
    return result


def contributing_cells(  # noqa: C901 - bounded D8 reverse traversal and safety checks
    directions: NDArray[np.integer],
    aoi: NDArray[np.bool_],
    *,
    allow_unknown_boundary: bool = False,
    require_complete: bool = True,
    valid_cells: NDArray[np.bool_] | None = None,
) -> NDArray[np.bool_]:
    """Delineate the union of cells draining to any selected area of interest.

    Parameters
    ----------
    directions : numpy.ndarray
        Two-dimensional integer grid of GRASS D8 codes from -8 through 8.
    aoi : numpy.ndarray
        Boolean seed mask on the same grid. Select at least one cell.
    allow_unknown_boundary : bool, optional
        Permit adjacent unknown cells, accepting possible omitted contributors.
    require_complete : bool, optional
        Reject a contributing area touching any edge of the raster.
    valid_cells : numpy.ndarray, optional
        Aligned mask of known flow directions. Unknown seeds are always
        rejected. Unknown neighbours cannot contribute or pass flow from
        farther upstream, even when the boundary is permitted.

    Returns
    -------
    numpy.ndarray
        Boolean mask including the seeds and all cells draining to them.

    Raises
    ------
    TypeError
        Flow direction data are not integers.
    ValueError
        Invalid grids, empty or unknown seeds, a detected routing cycle or
        a boundary that fails the chosen completeness checks.

    Notes
    -----
    Supply aligned rasters in a common CRS with identical extent, resolution
    and origin. Array shapes alone cannot establish georeferencing. Reverse
    traversal visits each contributing cell once with at most eight neighbours.
    """
    _check(directions, aoi)
    _check_valid_cells(directions, aoi, valid_cells)
    visited = aoi.copy()
    queue: deque[tuple[int, int]] = deque((int(r), int(c)) for r, c in zip(*np.nonzero(aoi), strict=True))
    while queue:
        row, col = queue.popleft()
        for ur, uc in incoming(directions, row, col):
            if not visited[ur, uc] and (valid_cells is None or valid_cells[ur, uc]):
                visited[ur, uc] = True
                queue.append((ur, uc))

    if not allow_unknown_boundary:
        _check_unknown_upstream_boundary(visited, valid_cells)

    # A directed cycle cannot represent terrain that drains to the AOI.
    # Detect any such cycle within the complete selected drainage subgraph.
    states = np.zeros(directions.shape, dtype=np.uint8)
    for rr, cc in zip(*np.nonzero(visited), strict=True):
        row, col = int(rr), int(cc)
        trail: list[tuple[int, int]] = []
        while visited[row, col] and states[row, col] == 0:
            states[row, col] = 1
            trail.append((row, col))
            dest = next_cell(directions, row, col)
            if dest is None:
                break
            row, col = dest
        else:
            if visited[row, col] and states[row, col] == 1:
                msg = "D8 flow-direction cycle within AOI contributing area"
                raise ValueError(msg)
        for r, c in trail:
            states[r, c] = 2

    if require_complete and (
        bool(np.any(visited[0, :]))
        or bool(np.any(visited[-1, :]))
        or bool(np.any(visited[:, 0]))
        or bool(np.any(visited[:, -1]))
    ):
        msg = "Contributing catchment touches DEM edge; supply wider terrain"
        raise ValueError(msg)
    return visited


def stream_mask(accumulation: NDArray[np.floating], *, cell_area_m2: float, min_area_m2: float) -> NDArray[np.bool_]:
    """Identify stream cells meeting an inclusive drainage area threshold.

    Parameters
    ----------
    accumulation : numpy.ndarray
        Finite contributing cell counts with NoData removed. Supply counts
        on a grid with uniform ground area per cell.
    cell_area_m2 : float
        Positive area per cell in m².
    min_area_m2 : float
        Positive minimum drainage area in m².

    Returns
    -------
    numpy.ndarray
        Boolean stream mask where count times cell area meets the threshold.
        This excludes smaller drainage paths within the catchment.

    Raises
    ------
    ValueError
        A nonpositive area or nonfinite accumulation was detected.

    Examples
    --------
    >>> stream_mask(np.array([[1., 2.]]), cell_area_m2=25, min_area_m2=50).tolist()
    [[False, True]]
    """
    if cell_area_m2 <= 0 or min_area_m2 <= 0:
        msg = "Cell area and stream threshold must be positive"
        raise ValueError(msg)
    if not np.all(np.isfinite(accumulation)):
        msg = "Accumulation must be finite and free of NoData"
        raise ValueError(msg)
    return accumulation * cell_area_m2 >= min_area_m2


def headwater_extensions(  # noqa: C901 - preserve D8 route semantics and path validation
    directions: NDArray[np.integer],
    stream: NDArray[np.bool_],
    accumulation: NDArray[np.floating],
    *,
    allowed_cells: NDArray[np.bool_] | None = None,
) -> list[list[tuple[int, int]]]:
    """Trace synthetic headwater paths upstream of stream initiation cells.

    Parameters
    ----------
    directions : numpy.ndarray
        Two-dimensional GRASS D8 direction grid.
    stream : numpy.ndarray
        Aligned boolean mask of threshold stream cells.
    accumulation : numpy.ndarray
        Aligned upstream accumulation, comparable across neighbouring cells.
    allowed_cells : numpy.ndarray, optional
        Restrict paths to this aligned boolean mask containing all stream cells.

    Returns
    -------
    list of list of tuple of int
        Paths of at least two (row, column) pairs ordered downstream to
        the first stream cell. These are inferred overland paths.

    Raises
    ------
    ValueError
        Inconsistent shapes, stream cells outside the mask or a traced cycle.

    Notes
    -----
    Follow the largest upstream accumulation at each junction. Equal values
    favour the smallest row then the smallest column. The routine uses grid
    indices and cannot establish mapped channel positions or lengths.
    A trace stops when no eligible upstream neighbour remains. A raster
    edge or mask can stop it before the actual drainage divide.
    """
    if directions.shape != stream.shape or stream.shape != accumulation.shape:
        msg = "Mismatched raster shapes"
        raise ValueError(msg)
    if allowed_cells is not None:
        if allowed_cells.shape != stream.shape:
            msg = "Allowed stream-analysis raster shape must match"
            raise ValueError(msg)
        if np.any(stream & ~allowed_cells):
            msg = "Threshold streams must lie inside stream-analysis cells"
            raise ValueError(msg)
    paths: list[list[tuple[int, int]]] = []
    for r, c in zip(*np.nonzero(stream), strict=True):
        start = (int(r), int(c))
        if any(stream[ur, uc] for ur, uc in incoming(directions, *start)):
            continue
        route = [start]
        current = start
        seen = {start}
        while True:
            choices = [
                p
                for p in incoming(directions, *current)
                if not stream[p] and (allowed_cells is None or allowed_cells[p])
            ]
            if not choices:
                break
            nxt = max(choices, key=lambda p: (float(accumulation[p]), -p[0], -p[1]))
            if nxt in seen:
                msg = "Cycle in synthetic headwater trace"
                raise ValueError(msg)
            seen.add(nxt)
            route.append(nxt)
            current = nxt
        if len(route) >= 2:
            paths.append(route[::-1])
    return paths
