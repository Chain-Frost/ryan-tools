"""Independent area/normalization regression on real BoM depths, synthetic geometry."""

from dataclasses import replace
from math import atanh, fsum, radians, sin, sqrt
from pathlib import Path

import numpy as np
import numpy.typing as npt
import pytest
from shapely.geometry import MultiPolygon, Polygon, box

from ryan_library.functions.hydrology.spatial_ifd import GDA94, IFDSource, SpatialIFDGrid
from ryan_library.functions.hydrology.spatial_ifd_catchments import catchment_weights
from ryan_library.functions.hydrology.spatial_ifd_rasters import read_reference_raster

BOM = Path(__file__).resolve().parents[2] / "test_data" / "hydrology" / "spatial-ifd-nsw-2026-12-01" / "bom2016"
SOURCE = IFDSource(("BoM", "Native reference"), "native-bom-synthetic-geometry", GDA94)
Bounds = tuple[float, float, float, float]
# These are deliberately constructed rectangles, not delineated catchments.
OUTER: Bounds = (152.582, -29.609, 152.660, -29.493)
HOLE: Bounds = (152.609, -29.571, 152.635, -29.541)
PART: Bounds = (152.675, -29.600, 152.711, -29.550)
GRS80_A = 6378137.0
GRS80_F = 1.0 / 298.257222101
GRS80_E2 = GRS80_F * (2.0 - GRS80_F)
GRS80_E = sqrt(GRS80_E2)


def _area_primitive(latitude: float) -> float:
    # Integral of du/(1 - e^2*u^2)^2, u = sin(geodetic latitude).
    u = sin(radians(latitude))
    return u / (2.0 * (1.0 - GRS80_E2 * u * u)) + atanh(GRS80_E * u) / (2.0 * GRS80_E)


def _rectangle_area(bounds: Bounds) -> float:
    """Closed-form ellipsoid area for longitude/latitude rectangle edges."""
    west, south, east, north = bounds
    if west >= east or south >= north:
        return 0.0
    latitude_integral = _area_primitive(north) - _area_primitive(south)
    return GRS80_A**2 * (1.0 - GRS80_E2) * radians(east - west) * latitude_integral


def _rectangle_overlap(first: Bounds, second: Bounds) -> float:
    west, south, east, north = first
    other_west, other_south, other_east, other_north = second
    overlap = (max(west, other_west), max(south, other_south), min(east, other_east), min(north, other_north))
    return _rectangle_area(overlap)


def _independent_areas() -> npt.NDArray[np.float64]:
    # Native edges independently transcribed from the BoM ASCII header.
    longitude_edges = (152.575, 152.600, 152.625, 152.650, 152.675, 152.700, 152.725)
    latitude_edges = (-29.475, -29.500, -29.525, -29.550, -29.575, -29.600, -29.625)
    areas = np.zeros((6, 6), dtype=np.float64)
    for row in range(6):
        for col in range(6):
            cell = (longitude_edges[col], latitude_edges[row + 1], longitude_edges[col + 1], latitude_edges[row])
            areas[row, col] = fsum(
                (_rectangle_overlap(cell, OUTER), -_rectangle_overlap(cell, HOLE), _rectangle_overlap(cell, PART))
            )
    return areas


def _reference_grid(duration: int, aep: int) -> SpatialIFDGrid:
    path = BOM / f"catchment_depth_{duration}min_{aep * 1000:05d}aep.txt.asc"
    reference = read_reference_raster(path, assume_crs=GDA94)
    assert reference.valid.all()
    # Use the actual BoM depth array directly. No synthetic ARR response or
    # claim that the reference has been acquired through the point cache.
    return SpatialIFDGrid(reference.spec, SOURCE, duration, aep, reference.depths_mm, 0, 0)


def test_native_bom_weighting_against_analytic_ellipsoid() -> None:
    """Compare production geodesic intersections against a closed-form integral."""
    outer = box(*OUTER)
    hole = box(*HOLE)
    geometry = MultiPolygon([Polygon(outer.exterior.coords, [hole.exterior.coords]), box(*PART)])
    grid = _reference_grid(120, 1)
    expected = _independent_areas()
    total = fsum((_rectangle_area(OUTER), -_rectangle_area(HOLE), _rectangle_area(PART)))
    actual = catchment_weights(grid.spec, geometry)
    assert expected.sum() == pytest.approx(total, rel=1e-12)
    assert actual.catchment_area_m2 == pytest.approx(total, rel=1e-6)
    assert actual.covered_area_m2 == pytest.approx(total, rel=1e-6)
    assert float(np.sum(np.abs(actual.areas_m2 - expected))) / total <= 1e-6
    np.testing.assert_array_equal(actual.areas_m2 > 0, expected > 0)

    for duration in (10, 60, 120, 360, 1440):
        for aep in (1, 10):
            event = _reference_grid(duration, aep)
            mean = float(np.sum(expected * event.depths_mm) / total)
            assert actual.mean_depth(event) == pytest.approx(mean, rel=1e-6)
            factors = actual.multipliers(event)
            np.testing.assert_allclose(factors, event.depths_mm / mean, rtol=1e-6, atol=0)
            factor_mean = float(np.sum(actual.areas_m2 * factors) / actual.covered_area_m2)
            assert factor_mean == pytest.approx(1.0, rel=0, abs=1e-12)

    with pytest.raises(ValueError, match="entire catchment"):
        catchment_weights(replace(grid.spec, rows=4), geometry)
    missing = grid.depths_mm.copy()
    missing[expected > 0] = -9999
    with pytest.raises(ValueError, match="positive"):
        actual.mean_depth(replace(grid, depths_mm=missing))
