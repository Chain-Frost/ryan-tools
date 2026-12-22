"""Windowed companion diagnostics for already prepared hydraulic grids."""

import json
from collections.abc import Sequence
from contextlib import ExitStack
from math import isfinite
from pathlib import Path
from typing import Any, Literal

import numpy as np
import rasterio
from numpy.typing import NDArray
from rasterio.windows import Window

from ..file_publication import staged_new_output
from .source_duration_style import build_duration_qml

Grid = NDArray[np.float64]
Mode = Literal["extrema", "difference", "duration"]
_BANDS = {
    "extrema": ("isolated_contrast", "exceeds_limit"),
    "difference": ("second_minus_first", "exceeds_limit", "valid_input_count"),
    "duration": ("critical_minutes", "winner_minus_second", "near_winner_count", "valid_input_count"),
}


def _read(source: Any, window: Window) -> Grid:
    values: Grid = source.read(1, window=window, out_dtype="float64")
    valid = (source.read_masks(1, window=window) != 0) & np.isfinite(values)
    if source.nodata is not None:
        valid &= values != source.nodata
    return np.where(valid, values, np.nan)


def _contrast(source: Any, window: Window) -> Grid:
    row, col, h, w = int(window.row_off), int(window.col_off), int(window.height), int(window.width)
    top, left = max(0, row - 1), max(0, col - 1)
    end_y, end_x = min(source.height, row + h + 1), min(source.width, col + w + 1)
    padded = np.full((h + 2, w + 2), np.nan)
    y, x = top - row + 1, left - col + 1
    padded[y : y + end_y - top, x : x + end_x - left] = _read(source, Window(left, top, end_x - left, end_y - top))
    centre = padded[1:-1, 1:-1]
    cross = (padded[:-2, 1:-1], padded[2:, 1:-1], padded[1:-1, :-2], padded[1:-1, 2:])
    high = np.maximum.reduce(cross)
    low = np.minimum.reduce(cross)
    return centre - np.clip(centre, low, high)


def _bands(sources: list[Any], window: Window, mode: Mode, limit: float, minutes: Sequence[int]) -> list[Grid]:
    if mode == "extrema":
        contrast = _contrast(sources[0], window)
        return [contrast, np.where(np.isfinite(contrast), abs(contrast) > limit, np.nan)]
    stack = np.stack([_read(source, window) for source in sources])
    support = np.isfinite(stack).sum(axis=0).astype(float)
    if mode == "difference":
        delta = stack[1] - stack[0]
        return [delta, np.where(np.isfinite(delta), abs(delta) > limit, np.nan), support]
    complete = support == len(sources)
    winner = np.asarray(minutes, dtype=float)[stack.argmax(axis=0)]
    highest = stack.max(axis=0)
    margin = highest - np.partition(stack, -2, axis=0)[-2]
    count = (highest - stack <= limit).sum(axis=0)
    return [np.where(complete, band, np.nan) for band in (winner, margin, count)] + [support]


def _check_inputs(sources: list[Any], unit: str) -> None:
    first = sources[0]
    if not unit.strip() or not first.crs or not first.crs.is_projected or first.transform.determinant == 0:
        msg = "Specify source units and a projected, nonsingular grid"
        raise ValueError(msg)
    for src in sources:
        if src.count != 1 or (src.shape, src.transform, src.crs) != (first.shape, first.transform, first.crs):
            msg = "Expected exactly aligned single-band grids in one projected CRS"
            raise ValueError(msg)
        if src.scales != (1.0,) or src.offsets != (0.0,) or src.dtypes[0].startswith("complex"):
            msg = "Supply unscaled real-valued grids"
            raise ValueError(msg)
        if src.units[0] and src.units[0].strip().casefold() != unit.strip().casefold():
            msg = f"Grid unit conflicts with {unit!r}"
            raise ValueError(msg)


def review_grids(
    inputs: Sequence[Path], destination: Path, *, mode: Mode, limit: float, unit: str, minutes: Sequence[int] = ()
) -> int:
    """Write an exclusive, QGIS-readable review GeoTIFF. Return evaluated cell count.

    Parameters
    ----------
    inputs, destination
        Already comparable single-band grids and a new output directory.
    mode, limit, unit
        Extrema uses signed distance outside the four-neighbour range. Difference
        subtracts first from second. Both flag absolute values strictly over limit.
        Duration compares precomputed statistics, counting cells' contenders within
        the inclusive limit of the maximum. All comparisons use the stated source unit.
    minutes
        Strictly increasing positive durations matching inputs. Earliest wins ties.

    Raises
    ------
    ValueError
        Incompatible inputs or zero complete evaluation cells.

    Examples
    --------
    Two duration values of 2 and 2 at 30 and 60 minutes give winner 30,
    margin 0 and two near winners even at a zero limit.
    """
    if mode not in _BANDS or not isfinite(limit) or limit < 0 or not inputs:
        msg = "Require a known mode, input grids and a finite nonnegative limit"
        raise ValueError(msg)
    if mode == "duration":
        if (
            len(inputs) < 2
            or len(minutes) != len(inputs)
            or list(minutes) != sorted(set(minutes))
            or any(type(m) is not int or not 0 < m <= 2**53 for m in minutes)
        ):
            msg = "Supply at least two durations in increasing positive whole minutes"
            raise ValueError(msg)
    elif minutes or len(inputs) != (1 if mode == "extrema" else 2):
        msg = "Extrema needs one grid, difference needs two, neither takes durations"
        raise ValueError(msg)
    # Resolve physical aliases so a duplicate input cannot inflate the number of contenders.
    if len({path.resolve(strict=True) for path in inputs}) != len(inputs):
        msg = "Repeated source path"
        raise ValueError(msg)
    evaluated = 0
    with staged_new_output(destination) as folder, ExitStack() as stack:
        sources = [stack.enter_context(rasterio.open(path)) for path in inputs]
        _check_inputs(sources, unit)
        first = sources[0]
        folder.mkdir()
        with rasterio.open(
            folder / "review.tif",
            "w",
            driver="GTiff",
            width=first.width,
            height=first.height,
            crs=first.crs,
            transform=first.transform,
            dtype="float64",
            count=len(_BANDS[mode]),
            nodata=np.nan,
            tiled=True,
            blockxsize=256,
            blockysize=256,
            compress="deflate",
            BIGTIFF="IF_SAFER",
        ) as target:
            for index, label in enumerate(_BANDS[mode], 1):
                target.set_band_description(index, label)
            target.update_tags(
                mode=mode,
                limit=str(limit),
                source_unit=unit,
                minutes=str(list(minutes)),
                source_paths=json.dumps([str(p.absolute()) for p in inputs]),
            )
            for _, window in target.block_windows(1):
                with np.errstate(over="raise", invalid="ignore"):
                    bands = _bands(sources, window, mode, limit, minutes)
                evaluated += int(np.isfinite(bands[0]).sum())
                target.write(np.stack(bands), window=window)
        if not evaluated:
            msg = "No cells with complete evaluation support"
            raise ValueError(msg)
        if mode == "duration":
            (folder / "review.qml").write_text(build_duration_qml(list(minutes)), encoding="utf-8")
    return evaluated
