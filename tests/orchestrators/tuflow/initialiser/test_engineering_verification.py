"""Deterministic persisted-raster engineering QA, without native solvers."""

from dataclasses import replace
from pathlib import Path

import fiona
import numpy as np
import pytest
import rasterio
from numpy.typing import NDArray
from rasterio.crs import CRS
from rasterio.transform import from_origin
from shapely.geometry import box
from shapely.ops import unary_union

from ryan_library.orchestrators.tuflow.initialiser.catchment_outputs import write_inflow_products
from ryan_library.orchestrators.tuflow.initialiser.catchments import delineate_inflows
from ryan_library.orchestrators.tuflow.initialiser.engineering_verification import (
    verify_entry_routing,
    verify_exclusion_interfaces,
    verify_reach_routing,
)
from ryan_library.orchestrators.tuflow.initialiser.geometry import detailed_analysis_cells, make_domain
from ryan_library.orchestrators.tuflow.initialiser.gis_writer import write_analysis, write_tuflow_layers
from ryan_library.orchestrators.tuflow.initialiser.subcatchment_outputs import write_reach_subcatchments
from ryan_library.orchestrators.tuflow.initialiser.subcatchments import delineate_reach_subcatchments


def _rasters(project: Path, directions: NDArray[np.int16], elevations: NDArray[np.float64]) -> None:
    terrain = project / "terrain/hydrology"
    terrain.mkdir(parents=True)
    for name, data in (("d8_direction", directions), ("analysis_dem", elevations)):
        with rasterio.open(
            terrain / f"{name}.tif",
            "w",
            driver="GTiff",
            height=12,
            width=12,
            count=1,
            dtype=data.dtype,
            crs="EPSG:28350",
            transform=from_origin(0, 12, 1, 1),
        ) as dst:
            dst.write(data, 1)


def test_entry_routing_and_signed_slope(tmp_path: Path) -> None:
    directions = np.zeros((12, 12), dtype=np.int16)
    directions[2:8, 4] = 6
    directions[3:8, 7] = 6
    elevations = np.broadcast_to(np.arange(12, dtype=np.float64)[:, None], directions.shape).copy()
    _rasters(tmp_path, directions, elevations)
    gis = tmp_path / "model/gis"
    gis.mkdir(parents=True)
    aoi = box(4.2, 3.2, 7.8, 3.8)
    transform = from_origin(0, 12, 1, 1)
    entries = delineate_inflows(directions, elevations, [aoi], transform=transform)
    write_inflow_products(
        gis / "inflow_catchments.gpkg",
        aois=[aoi],
        inflows=entries,
        transform=transform,
        crs_wkt=CRS.from_epsg(28350).to_wkt(),
    )
    result = verify_entry_routing(tmp_path)
    assert result["entries"] == result["verified_longest_paths"] == 2
    assert result["negative_slopes"] == 2
    assert result["cumulative_area_by_aoi_m2"] == {1: 15.0}


@pytest.mark.parametrize("damaged_active", [False, True])
def test_reach_routing_and_exclusion_inventory(tmp_path: Path, damaged_active: bool) -> None:
    directions = np.zeros((12, 12), dtype=np.int16)
    directions[3:8, 6] = 6
    elevations = np.broadcast_to(20.0 - np.arange(12, dtype=np.float64)[:, None], directions.shape).copy()
    _rasters(tmp_path, directions, elevations)
    gis = tmp_path / "model/gis/EXG"
    gis.mkdir(parents=True)
    crs = CRS.from_epsg(28350).to_wkt()
    transform = from_origin(0, 12, 1, 1)
    aoi = box(6.2, 3.2, 6.8, 3.8)
    domain = make_domain(
        directions,
        aoi=aoi,
        transform=transform,
        raster_bounds=(0, 0, 12, 12),
        buffer_m=0.25,
        exclusions=unary_union([box(6.1, 6.1, 6.7, 6.9), box(6.4, 6.1, 6.9, 6.9)]),
    )
    if damaged_active:
        domain = replace(domain, active=domain.active.difference(box(6.4, 3.4, 6.6, 3.6)))
    for name, props in (
        ("2d_code", {"Code": "int"}),
        ("2d_loc", {"Comment": "str:250"}),
        ("2d_rf", {"Name": "str:100", "f1": "float"}),
    ):
        path = gis / f"{name}_EXG_01_R.gpkg"
        with fiona.open(path, "w", driver="GPKG", schema={"geometry": "Polygon", "properties": props}, crs_wkt=crs):
            pass
    write_tuflow_layers(tmp_path, scenario="EXG", domain=domain, rainfall_name="RF01")
    analysis = gis.parent / "hydrology.gpkg"
    write_analysis(analysis, domain=domain, crs_wkt=crs, analyse_exclusions=True)
    stream = np.zeros_like(directions, dtype=bool)
    stream[5:9, 6] = True
    reaches = delineate_reach_subcatchments(
        directions,
        np.ones_like(elevations),
        domain.contributing_cells,
        domain.contributing_cells,
        stream,
        elevations,
        [aoi],
        transform=transform,
    )
    write_reach_subcatchments(analysis, reaches, crs_wkt=crs, transform=transform)
    reach_qa = verify_reach_routing(tmp_path)
    assert reach_qa["local_area_m2"] == reach_qa["full_contributing_area_m2"] == 6
    assert reach_qa["verified_channel_outlets"] == 1
    if damaged_active:
        with pytest.raises(ValueError, match="Active geometry loses protected area"):
            verify_exclusion_interfaces(tmp_path)
        return
    report = verify_exclusion_interfaces(tmp_path)
    assert report["applied_exclusion_area_m2"] == pytest.approx(0.64)
    assert report["full_active_area_m2"] - report["active_area_m2"] == pytest.approx(0.64)
    assert report["exclusion_touched_cells"] == 1
    assert report["interfaces"][0]["excluded_cell"] == (5, 6)
    assert report["interfaces"][0]["downstream_cell"] == (6, 6)
    assert report["interfaces"][0]["status"] == "candidate_missing_inflow"
    assert report["interface_status"] == "engineering_review_required"
    assert report["interfaces"][0]["upstream_touched_cells"] == 1
    assert report["interfaces"][0]["upstream_excluded_polygon_area_m2"] == pytest.approx(0.64)
    assert report["unassigned_touched_cells"] == 0
    assert report["unassigned_exclusion_area_m2"] == pytest.approx(0.0)


@pytest.mark.parametrize(("analyse_exclusions", "wrong_mask"), [(False, False), (True, False), (False, True), (True, True)])
def test_entry_status_requires_persisted_omission_evidence(
    tmp_path: Path, analyse_exclusions: bool, wrong_mask: bool
) -> None:
    directions = np.zeros((12, 12), dtype=np.int16)
    directions[3:8, 6] = 6
    elevations = np.broadcast_to(20.0 - np.arange(12, dtype=np.float64)[:, None], directions.shape).copy()
    _rasters(tmp_path, directions, elevations)
    gis = tmp_path / "model/gis"
    gis.mkdir(parents=True)
    crs = CRS.from_epsg(28350).to_wkt()
    transform = from_origin(0, 12, 1, 1)
    aoi = box(6.2, 3.2, 6.8, 3.8)
    domain = make_domain(
        directions,
        aoi=aoi,
        transform=transform,
        raster_bounds=(0, 0, 12, 12),
        buffer_m=0.25,
        exclusions=box(6.1, 6.1, 6.9, 6.9),
    )
    write_analysis(gis / "hydrology.gpkg", domain=domain, crs_wkt=crs, analyse_exclusions=analyse_exclusions)
    mask = detailed_analysis_cells(
        domain, transform=transform, analyse_exclusions=not analyse_exclusions if wrong_mask else analyse_exclusions
    )
    entries = delineate_inflows(directions, elevations, [aoi], transform=transform, analyse_cells=mask)
    write_inflow_products(
        gis / "inflow_catchments.gpkg", aois=[aoi], inflows=entries, transform=transform, crs_wkt=crs
    )
    if wrong_mask:
        with pytest.raises(ValueError, match="Entry exclusion status differs"):
            verify_entry_routing(tmp_path)
    else:
        result = verify_entry_routing(tmp_path)
        assert result["entries"] == 1
        assert result["excluded_paths"] == int(not analyse_exclusions)
        assert result["verified_longest_paths"] == int(analyse_exclusions)
