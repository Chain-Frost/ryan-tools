"""Delineate a synthetic D8 catchment and estimate review-stage Pilbara flows.

The supplied GRASS-style directions are already conditioned. The 40 connected
5 km square cells lie inside a padded GDA2020 / MGA zone 50 grid. The synthetic
mainstream rises 110 m above the outlet over 55 km. Regional suitability and
rainfall values are assumed for this example. It needs no GRASS executable,
terrain files, service calls or native hydraulic model.

The checks use 1,000 km² of contributing area, a slope of 2 m/km and the
Flavell Pilbara 2000 equations and factors at 20- and 100-year source ARIs.
"""

from math import isclose

import numpy as np
from pyproj import Transformer
from rasterio.transform import from_origin
from ryan_hydrology.functions.hydrology.regional_flow.methods import Catchment, MethodRun, calculate
from ryan_spatial.functions.geometry.raster_coordinates import pixel_centre
from shapely.geometry import Point

from ryan_library.functions.hydrology.profiles import equal_area_slope
from ryan_library.orchestrators.tuflow.initialiser.catchments import delineate_outlet_catchments

CELL_SIZE_M = 5_000
CONTRIBUTING_ROWS = 10
GRID_CRS = "EPSG:7850"
GEOGRAPHIC_CRS = "EPSG:4326"


def run_exchange(cell_size_m: int, contributing_rows: int) -> tuple[float, float, float, MethodRun]:
    """Return synthetic area in km², length in km, slope in m/km and review flows."""
    outlet_cell = (contributing_rows, 2)
    directions = np.zeros((contributing_rows + 2, 6), dtype=np.int16)
    directions[1:-1, 1] = 8  # East into the mainstream.
    directions[1:contributing_rows, 2] = 6  # South down the mainstream.
    directions[1:-1, 3:5] = 4  # West into the mainstream.
    rows, columns = np.indices(directions.shape)
    elevations_m = 100.0 + 10.0 * (outlet_cell[0] - rows + np.abs(columns - outlet_cell[1]))

    # Put the middle of the contributing rectangle at the chosen synthetic centroid.
    project = Transformer.from_crs(GEOGRAPHIC_CRS, GRID_CRS, always_xy=True)
    centre_x, centre_y = project.transform(118.5, -22.5)
    transform = from_origin(
        centre_x - 3 * cell_size_m, centre_y + (1 + contributing_rows / 2) * cell_size_m, cell_size_m, cell_size_m
    )
    outlet = Point(*pixel_centre(transform, *outlet_cell))
    (basin,) = delineate_outlet_catchments(
        directions,
        elevations_m,
        np.zeros(directions.shape, dtype=float),  # Accumulation is used for snapping, disabled here.
        [outlet],
        transform=transform,
        valid_cells=np.ones(directions.shape, dtype=bool),
    )
    area_km2 = basin.area_m2 / 1_000_000
    if basin.status != "complete" or not isclose(basin.polygon.area / 1_000_000, area_km2):
        msg = f"Expected a complete polygon matching its raster area, got {basin.status} and {area_km2:g} km²"
        raise AssertionError(msg)

    # Follow the nominated synthetic profile upstream along column 2, then east on row 1.
    upstream_route = [(row, 2) for row in range(contributing_rows, 0, -1)] + [(1, 3), (1, 4)]
    profile = np.array([elevations_m[cell] for cell in upstream_route])
    distances_m = np.arange(profile.size, dtype=float) * cell_size_m
    length_km = float(distances_m[-1]) / 1_000
    slope_m_per_km = equal_area_slope(distances_m, profile) * 1_000

    geographic = Transformer.from_crs(GRID_CRS, GEOGRAPHIC_CRS, always_xy=True)
    centroid = basin.polygon.centroid
    lon, lat = geographic.transform(centroid.x, centroid.y)
    outlet_lon, outlet_lat = geographic.transform(outlet.x, outlet.y)
    catchment = Catchment(
        {
            "catchment_id": "SYNTHETIC",
            "region": "pilbara_typical",
            "region_evidence": "Synthetic typical-region assumption",
            "geometry_source": "Synthetic D8 grid in GDA2020 / MGA zone 50",
            "slope_source": "Synthetic linear mainstream profile",
            "slope_method": "equal_area_mainstream",
            "area_km2": str(area_km2),
            "mainstream_length_km": str(length_km),
            "eas_m_per_km": str(slope_m_per_km),
            "coordinate_crs": GEOGRAPHIC_CRS,
            "centroid_lon_deg": str(lon),
            "centroid_lat_deg": str(lat),
            "outlet_lon_deg": str(outlet_lon),
            "outlet_lat_deg": str(outlet_lat),
            "mar_mm": "300",
            "rain_12h_50ari_mm": "190",
            "rain_24h_50ari_mm": "220",
            "rainfall_source": "Synthetic sample-domain assumptions",
        }
    )
    return area_km2, length_km, slope_m_per_km, calculate(catchment, "FLAVELL_PILBARA_2000")


def main() -> None:
    """Check delineation, the geometry-to-hydrology handoff and the estimated flows."""
    area_km2, length_km, slope_m_per_km, result = run_exchange(CELL_SIZE_M, CONTRIBUTING_ROWS)
    if area_km2 != 1_000.0 or length_km != 55.0 or not isclose(slope_m_per_km, 2.0):
        msg = (
            f"Expected 1,000 km², 55 km and 2 m/km, got {area_km2:g} km², {length_km:g} km and {slope_m_per_km:g} m/km"
        )
        raise AssertionError(msg)
    if result.status != "CALCULATED_REVIEW" or result.blocked:
        msg = f"Unexpected review outcome: {result.status}, {result.reason}, {result.blocked}"
        raise AssertionError(msg)
    # Independent arithmetic: equation 5 governs Q20 and the 1,000 km² Q100 factor is 3.03.
    for ari, expected in ((20, 686.743107739), (100, 2080.831616451)):
        actual = result.flows[ari]
        if not isclose(actual, expected, rel_tol=1e-9):
            msg = f"Expected Q{ari} = {expected} m³/s, got {actual}"
            raise AssertionError(msg)

    print(f"{area_km2:,.0f} km², mainstream {length_km:g} km, equal-area slope {slope_m_per_km:g} m/km")
    print(f"{result.status}: Q20 {result.flows[20]:,.3f} m³/s, Q100 {result.flows[100]:,.3f} m³/s")


if __name__ == "__main__":
    main()
