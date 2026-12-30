"""Native grid, packing and optional exact release replay."""

import hashlib
import os
from importlib import import_module
from pathlib import Path

import numpy as np
import pytest
from pyproj import Geod, Transformer
from shapely.geometry import Point, Polygon, box
from shapely.geometry.base import BaseGeometry

from ryan_library.functions.engineering_units import Quantity
from ryan_library.functions.hydrology import datapack_ifd
from ryan_library.functions.hydrology.datapack_ifd import (
    read_wa_curves,
    resolve_wa_ifd,
)
from ryan_library.functions.hydrology.nested_storms import GridEvidence


def test_published() -> None:
    root = os.getenv("WA_IFD_ROOT")
    if not root:
        pytest.skip("Supply extracted v1.2 directory and public inventory")
    folder = Path(root)
    path = resolve_wa_ifd(folder, folder / "datapack-v1.2.json")
    sites = {"point": Point(118.0125, -22.2625), "polygon": box(118.005, -22.27, 118.02, -22.255)}
    curves = read_wa_curves(path, dict(sites), ("01000",), (60, 1440))
    for site in sites:
        curve = curves[site, "01000"]
        assert [a.point_depth_mm for a in curve.anchors] == pytest.approx([64.1, 286])
        assert all(a.arf == 1 and a.rainfall_factor == 1 for a in curve.anchors)
    with pytest.raises(ValueError, match="Unknown native event"):
        read_wa_curves(path, dict(sites), ("1%",), (60,))


@pytest.fixture
def native_grid(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, str]:
    """Read a real HDF5 file with the production catalogue size and a small populated window."""
    h5py = pytest.importorskip("h5py")
    path = tmp_path / "grid.nc"
    with h5py.File(path, "w") as dataset:
        status = dataset.create_dataset("acquisition_status", (352, 212), dtype="uint8")
        status[350, 209:212] = 1
        for divisor, count in ((1, 1), (10, 1), (100, 1), (1000, 519)):
            token = f"{divisor:05d}"
            dataset.create_dataset(f"probability_token_divisor_{divisor}", data=[token.encode()] * count)
            dataset.create_dataset(f"duration_minutes_divisor_{divisor}", data=np.arange(60, 60 + count))
        grid = dataset.create_dataset("rainfall_depth_divisor_1000", (1, 352, 212), dtype="uint16")
        grid.attrs["_FillValue"] = 65535
        grid.attrs["scale_factor"] = 0.001
        grid[0, 350, 209:212] = [65535, 0, 2000]
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    monkeypatch.setattr(datapack_ifd, "SHA256", digest)
    return path, digest


def test_receipts_from_native_grid(native_grid: tuple[Path, str]) -> None:
    path, digest = native_grid
    polygon = box(118.005, -22.270, 118.045, -22.255)
    project = Transformer.from_crs(4283, 28350, always_xy=True)
    unproject = Transformer.from_crs(28350, 4283, always_xy=True)
    projected_coordinates = [project.transform(x, y) for x, y in polygon.exterior.coords]
    projected = Polygon(projected_coordinates)
    sites: dict[str, BaseGeometry] = {
        "A": Point(118.0125, -22.2625),
        "B": polygon,
        "C": Polygon([unproject.transform(x, y) for x, y in projected_coordinates]),
    }
    curves = read_wa_curves(path, dict(sites), ("01000",), (60,), include_evidence=True)
    first, second = curves["A", "01000"], curves["B", "01000"]
    assert first.anchors[0].point_depth_mm == 0
    assert second.anchors[0].point_depth_mm == pytest.approx(1)
    a, b = first.evidence, second.evidence
    assert isinstance(a, GridEvidence)
    assert isinstance(b, GridEvidence)
    assert a.contributing_cells == 1
    assert a.contributing_area_m2 is None
    assert b.contributing_cells == 2
    assert b.contributing_area_m2 is not None
    assert b.contributing_area_m2 > 0
    assert b.rows == (350, 351)
    assert b.columns == (210, 212)
    assert b.sha256 == digest
    assert b.bands[0].scale == 0.001
    assert b.bands[0].fill == 65535
    assert b.geometry_wkb_sha256 == hashlib.sha256(sites["B"].wkb).hexdigest()
    assert read_wa_curves(path, dict(sites), ("01000",), (60,))["B", "01000"].evidence is None

    projected_curve = curves["C", "01000"]
    assert projected_curve.anchors[0].point_depth_mm == pytest.approx(second.anchors[0].point_depth_mm, rel=1e-9)
    projected_evidence = projected_curve.evidence
    assert isinstance(projected_evidence, GridEvidence)
    assert b.crs == projected_evidence.crs == "EPSG:4283"
    assert projected_evidence.contributing_area_m2 == pytest.approx(b.contributing_area_m2, rel=1e-9)
    longitude, latitude = polygon.exterior.xy
    geodesic_area, _ = Geod(ellps="GRS80").polygon_area_perimeter(np.asarray(longitude), np.asarray(latitude))
    assert b.contributing_area_m2 == pytest.approx(abs(geodesic_area), rel=1e-6)

    assert (first.depth_basis, second.depth_basis) == ("point", "catchment_mean_point_depth")
    for curve in curves.values():
        (anchor,) = curve.anchors
        assert curve.aep == "01000"
        assert curve.original_unit == "mm"
        assert curve.climate_input_adjusted is False
        assert anchor.arf == anchor.rainfall_factor == 1
        assert type(anchor.duration_min) is int
        assert Quantity(anchor.duration_min, "min").to("s").value == 3600
    with pytest.raises(ValueError, match="Missing WA depth"):
        read_wa_curves(path, {"fill": Point(117.9875, -22.2625)}, ("01000",), (60,))
    with pytest.raises(ValueError, match="Unknown native event"):
        read_wa_curves(path, sites, ("1%",), (60,))
    with pytest.raises(ValueError, match="Outside WA native grid"):
        read_wa_curves(path, {"projected": projected}, ("01000",), (60,))


def test_native_depth_to_pmp_gross_storm(native_grid: tuple[Path, str]) -> None:
    """Exercise the optional Toolkit with a synthetic, unadjusted uniform footprint."""
    pytest.importorskip("pmp_toolkit")
    units = import_module("pmp_toolkit.core.units")
    models = import_module("pmp_toolkit.rainfall.model_exports")
    path, _ = native_grid
    curve = read_wa_curves(path, {"site": Point(118.0375, -22.2625)}, ("01000",), (60,))["site", "01000"]
    (anchor,) = curve.anchors
    reference = curve.source

    # Explicit synthetic transfer of the point depth to a uniform 1 km² footprint.
    # Keep the native event token and source reference separate from the magnitude.
    area = units.Quantity(100, "ha", kind="area")
    duration = units.Quantity(anchor.duration_min, "min", kind="duration")
    depth = units.Quantity(anchor.point_depth_mm, curve.original_unit, kind="rainfall_depth")
    subarea = models.SubareaRainfall.from_quantities(subarea_id="site", area=area, gross_depth=depth, depths=(depth,))
    parent = models.ParentGrossTarget.from_quantities(
        event_id=curve.aep,
        depth_kind="historical",
        depth_reference=reference,
        duration=duration,
        area=area,
        gross_depth=depth,
    )
    storm = models.GrossStorm.from_quantities(
        event_id=curve.aep,
        depth_kind="historical",
        depth_reference=reference,
        time_edges=(units.Quantity(0, "s"), duration),
        subareas=(subarea,),
        parent_target=parent,
    )
    assert subarea == models.SubareaRainfall("site", 1.0, 2.0, (2.0,))
    assert storm.time_edges_seconds == (0, 3600)
    assert storm.total_volume_m3 == parent.volume_m3 == 2000
    assert storm.parent_target_verified
    assert (storm.event_id, storm.depth_reference) == ("01000", reference)
    area_km2 = area.to("km²")
    duration_seconds = duration.to("s")
    assert (area_km2.value, area_km2.unit, area_km2.supplied) == (1, "km²", area)
    assert (duration_seconds.value, duration_seconds.unit, duration_seconds.supplied) == (3600, "s", duration)
    with pytest.raises(ValueError, match="Expected whole seconds"):
        units.Quantity(0.5, "s", kind="duration").seconds()
    with pytest.raises(ValueError, match="Expected rainfall_depth"):
        models.SubareaRainfall.from_quantities(
            subarea_id="site",
            area=area,
            gross_depth=units.Quantity(anchor.point_depth_mm, "mm", kind="epw"),
            depths=(depth,),
        )
    for invalid_unit in ("mm/h", ""):
        with pytest.raises(ValueError):
            models.SubareaRainfall.from_quantities(
                subarea_id="site",
                area=area,
                gross_depth=units.Quantity(anchor.point_depth_mm, invalid_unit),
                depths=(depth,),
            )
