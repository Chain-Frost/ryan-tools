"""Windowed companion diagnostics for already prepared hydraulic grids."""

from __future__ import annotations

import json
from collections.abc import Iterable, Iterator, Sequence
from contextlib import ExitStack
from math import hypot, isfinite
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Protocol, cast

import numpy as np
import rasterio
from numpy.typing import NDArray
from rasterio.windows import Window

from ..file_publication import staged_new_output
from .source_duration_style import build_duration_qml

if TYPE_CHECKING:
    from affine import Affine
    from fiona.model import FeatureRecord

Grid = NDArray[np.float64]
Mode = Literal["extrema", "difference", "duration", "checkerboard", "gradient"]
_BANDS: dict[Mode, tuple[str, ...]] = {
    "extrema": ("isolated_contrast", "exceeds_limit"),
    "difference": ("second_minus_first", "exceeds_limit", "valid_input_count"),
    "duration": ("critical_minutes", "winner_minus_second", "near_winner_count", "valid_input_count"),
    "checkerboard": ("diagonal_separation", "exceeds_limit"),
    "gradient": ("max_abs_gradient", "exceeds_limit", "column_gradient", "row_gradient"),
}
REVIEW_MODES = tuple(_BANDS)
_SINGLE_GRID_MODES = ("extrema", "checkerboard", "gradient")


class FlagWriter(Protocol):
    """Fiona collection interface for batched review features."""

    def writerecords(self, records: Iterable[FeatureRecord]) -> None: ...


def read_grid_band(source: Any, window: Window | None = None, *, band: int = 1) -> Grid:
    """Read float64 values with both the nodata sentinel and explicit mask honoured."""
    values: Grid = source.read(band, window=window, out_dtype="float64")
    valid = (source.read_masks(band, window=window) != 0) & np.isfinite(values)
    nodata = source.nodatavals[band - 1]
    if nodata is not None:
        valid &= values != nodata
    return np.where(valid, values, np.nan)


def _neighbourhood(source: Any, window: Window) -> Grid:
    row, col, h, w = int(window.row_off), int(window.col_off), int(window.height), int(window.width)
    top, left = max(0, row - 1), max(0, col - 1)
    end_y, end_x = min(source.height, row + h + 1), min(source.width, col + w + 1)
    padded = np.full((h + 2, w + 2), np.nan)
    y, x = top - row + 1, left - col + 1
    padded[y : y + end_y - top, x : x + end_x - left] = read_grid_band(
        source, Window(left, top, end_x - left, end_y - top)
    )
    return padded


def _contrast(padded: Grid) -> Grid:
    centre = padded[1:-1, 1:-1]
    cross = (padded[:-2, 1:-1], padded[2:, 1:-1], padded[1:-1, :-2], padded[1:-1, 2:])
    high = np.maximum.reduce(cross)
    low = np.minimum.reduce(cross)
    return centre - np.clip(centre, low, high)


def _diagonal_separation(padded: Grid) -> Grid:
    northwest, northeast = padded[1:-1, 1:-1], padded[1:-1, 2:]
    southwest, southeast = padded[2:, 1:-1], padded[2:, 2:]
    northwest_high = np.minimum(northwest, southeast) - np.maximum(northeast, southwest)
    northeast_high = np.minimum(northeast, southwest) - np.maximum(northwest, southeast)
    return np.maximum(np.maximum(northwest_high, northeast_high), 0)


def _gradient_spacing(source: Any) -> tuple[float, float]:
    transform = source.transform
    _, to_metres = source.crs.linear_units_factor
    column_metres = hypot(transform.a, transform.d) * to_metres
    row_metres = hypot(transform.b, transform.e) * to_metres
    if not all(isfinite(distance) and distance > 0 for distance in (column_metres, row_metres)):
        msg = "Expected finite positive grid spacing in projected metres"
        raise ValueError(msg)
    return column_metres, row_metres


def _flags(values: Grid, limit: float) -> Grid:
    return np.where(np.isfinite(values), abs(values) > limit, np.nan)


def _bands(
    sources: list[Any],
    window: Window,
    mode: Mode,
    limit: float,
    minutes: Sequence[int],
    spacing: tuple[float, float] | None,
) -> list[Grid]:
    if mode in _SINGLE_GRID_MODES:
        padded = _neighbourhood(sources[0], window)
        if mode == "extrema":
            contrast = _contrast(padded)
            return [contrast, _flags(contrast, limit)]
        if mode == "checkerboard":
            separation = _diagonal_separation(padded)
            return [separation, _flags(separation, limit)]
        if spacing is None:
            msg = "Gradient review requires projected grid spacing"
            raise ValueError(msg)
        centre = padded[1:-1, 1:-1]
        column = (padded[1:-1, 2:] - centre) / spacing[0]
        row = (padded[2:, 1:-1] - centre) / spacing[1]
        maximum = np.fmax(abs(column), abs(row))
        return [maximum, _flags(maximum, limit), column, row]
    stack = np.stack([read_grid_band(source, window) for source in sources])
    support = np.isfinite(stack).sum(axis=0).astype(float)
    if mode == "difference":
        delta = stack[1] - stack[0]
        return [delta, _flags(delta, limit), support]
    complete = support == len(sources)
    winner = np.asarray(minutes, dtype=float)[stack.argmax(axis=0)]
    highest = stack.max(axis=0)
    margin = highest - np.partition(stack, -2, axis=0)[-2]
    count = (highest - stack <= limit).sum(axis=0)
    return [np.where(complete, band, np.nan) for band in (winner, margin, count)] + [support]


def _flag_features(
    bands: list[Grid], window: Window, transform: Affine, mode: Mode, limit: float, unit: str
) -> Iterator[FeatureRecord]:
    checkerboard = mode == "checkerboard"
    scores = (("", bands[0]),) if checkerboard else (("column", bands[2]), ("row", bands[3]))
    for direction, values in scores:
        for y, x in zip(*np.nonzero(abs(values) > limit), strict=True):
            row, col = int(window.row_off) + int(y), int(window.col_off) + int(x)
            properties: dict[str, int | float | str] = {
                "row": row,
                "col": col,
                "score": float(values[y, x]),
                "limit": limit,
                "score_unit": unit,
            }
            points: list[Sequence[float]]
            if checkerboard:
                points = [(col, row), (col, row + 2), (col + 2, row + 2), (col + 2, row), (col, row)]
                transform.itransform(points)
                geometry = {"type": "Polygon", "coordinates": [points]}
            else:
                properties["direction"] = direction
                start = (col + 0.5, row + 0.5)
                end = (col + 1.5, row + 0.5) if direction == "column" else (col + 0.5, row + 1.5)
                points = [start, end]
                transform.itransform(points)
                geometry = {"type": "LineString", "coordinates": points}
            yield {"geometry": geometry, "properties": properties}


def validate_review_sources(sources: list[Any], unit: str) -> None:
    """Require aligned unscaled single-band grids with a shared projected CRS."""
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


def _check_request(inputs: Sequence[Path], mode: Mode, limit: float, minutes: Sequence[int]) -> None:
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
    elif minutes or len(inputs) != (1 if mode in _SINGLE_GRID_MODES else 2):
        msg = f"{mode} needs {'one grid' if mode in _SINGLE_GRID_MODES else 'two grids'} and takes no durations"
        raise ValueError(msg)
    # Resolve physical aliases so a duplicate input cannot inflate the number of contenders.
    if len({path.resolve(strict=True) for path in inputs}) != len(inputs):
        msg = "Repeated source path"
        raise ValueError(msg)


def _open_flags(folder: Path, source: Any, mode: Mode, stack: ExitStack) -> FlagWriter | None:
    if mode not in ("checkerboard", "gradient"):
        return None
    import fiona

    properties = {"row": "int", "col": "int", "score": "float", "limit": "float", "score_unit": "str"}
    if mode == "gradient":
        properties["direction"] = "str"
    collection = stack.enter_context(
        fiona.open(
            folder / "flags.gpkg",
            "w",
            driver="GPKG",
            layer=mode,
            crs_wkt=source.crs.to_wkt(),
            schema={"geometry": "Polygon" if mode == "checkerboard" else "LineString", "properties": properties},
        )
    )
    # The local Fiona stub omits its batched write method.
    return cast(FlagWriter, collection)


def review_grids(
    inputs: Sequence[Path], destination: Path, *, mode: Mode, limit: float, unit: str, minutes: Sequence[int] = ()
) -> int:
    """Write a QGIS-readable review in a new directory. Return evaluated anchor count.

    Parameters
    ----------
    inputs, destination
        Already comparable single-band grids and a new output directory.
    mode, limit, unit
        Extrema uses signed distance outside the four-neighbour range. Difference
        subtracts first from second. Checkerboard measures the separation of two
        alternating diagonals in fully valid 2-by-2 windows, anchored at their
        top-left cell. A window without strictly separated diagonals scores zero.
        Gradient compares each valid cell with its next column and next row,
        independently. Signed changes are divided by the centre-to-centre
        distance in projected metres, so its limit is in source units per metre.
        These four modes flag absolute scores strictly over limit. Checkerboard
        and gradient include a GeoPackage of flagged windows or edges, respectively.
        Duration compares precomputed statistics, counting cells' contenders within
        the inclusive limit of the maximum. Supply the source unit in every mode.
    minutes
        Strictly increasing positive durations matching inputs. Earliest wins ties.

    Raises
    ------
    ValueError
        Incompatible inputs or zero evaluated anchors.

    Examples
    --------
    Two duration values of 2 and 2 at 30 and 60 minutes give winner 30,
    margin 0 and two near winners even at a zero limit.
    """
    _check_request(inputs, mode, limit, minutes)
    evaluated = 0
    with staged_new_output(destination) as folder, ExitStack() as stack:
        sources = [stack.enter_context(rasterio.open(path)) for path in inputs]
        validate_review_sources(sources, unit)
        first = sources[0]
        spacing = _gradient_spacing(first) if mode == "gradient" else None
        score_unit = f"{unit} per projected m" if mode == "gradient" else unit
        folder.mkdir()
        flags = _open_flags(folder, first, mode, stack)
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
            if flags is not None:
                target.update_tags(score_unit=score_unit)
            if spacing is not None:
                target.update_tags(column_spacing_m=str(spacing[0]), row_spacing_m=str(spacing[1]))
            for _, window in target.block_windows(1):
                with np.errstate(over="raise", invalid="ignore"):
                    bands = _bands(sources, window, mode, limit, minutes, spacing)
                evaluated += int(np.isfinite(bands[0]).sum())
                target.write(np.stack(bands), window=window)
                if flags is not None and np.any(bands[1] == 1):
                    flags.writerecords(_flag_features(bands, window, first.transform, mode, limit, score_unit))
        if not evaluated:
            msg = "No cells with complete evaluation support"
            raise ValueError(msg)
        if mode == "duration":
            (folder / "review.qml").write_text(build_duration_qml(list(minutes)), encoding="utf-8")
    return evaluated
