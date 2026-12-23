"""Build a small, entirely synthetic hydraulic review project in a new folder."""

import argparse
from importlib import import_module
from pathlib import Path

import numpy as np
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import LineString, box, mapping

from ryan_library.functions.file_publication import staged_new_output

_CONFIG = """project_root = "."
prefix = "DEMO"
run_id = "north"
xmdf = "north.xmdf"
mesh = "north.2dm"
project_crs = "EPSG:28350"
result_crs = "EPSG:28350"
time_hours = 1.0
confirm_result_si = true
channels = {path="site.gpkg", layer="sites"}
channel_id_field = "Code"
station_mode = "polygon"
output_directory = "sections"
output_layer = "2d_po_DEMO_L"
criteria_rationale = "Synthetic 10 m mesh with uniform northward unit flow. Trial controls only."
[criteria]
radius_m = 22
spacing_m = 10
cell_size_m = 10
min_depth_m = 0.01
min_vector_magnitude = 0.01
min_coverage = 1.0
min_coherence = 0.95
min_samples = 5
min_crossing_cells = 3
geometry_tolerance_m = 0.001
"""


_AUDIT = """xmdf = "north.xmdf"
mesh = "north.2dm"
result_crs = "EPSG:28350"
confirm_result_si = true
times_hours = [0, 1, 2]
output_directory = "audit_bundle"

[[layers]]
path = "sections/2d_po_DEMO_L.gpkg"
layer = "2d_po_DEMO_L"
role = "proposed"

[[layers]]
path = "site.gpkg"
layer = "manual"
role = "existing"
id_field = "Code"
native_po = false

[criteria]
max_step_m = 5
min_depth_m = 0.01
min_coverage = 1
significant_flow_m3s = 0.1
"""


def _mesh(folder: Path) -> None:
    rows = ["MESH2D 500000 7000000 0 9 9 10 10", 'MESHNAME "Synthetic north"']
    for j in range(9):
        for i in range(9):
            n = 10 * j + i + 1
            rows.append(f"E4Q {9 * j + i + 1} {n} {n + 1} {n + 11} {n + 10} 1")
    for j in range(10):
        for i in range(10):
            rows.append(f"ND {10 * j + i + 1} {500000 + 10 * i} {7000000 + 10 * j} 10")
    (folder / "north.2dm").write_text("\n".join(rows) + "\n", encoding="ascii")
    with import_module("h5py").File(folder / "north.xmdf", "w") as file:
        file.create_dataset("File Type", data=np.asarray([b"XMDF"]))
        group = file.create_group("Mesh/Temporal")
        for name, unit in (("Depth", "m"), ("Unit Flow", "m^2/s")):
            layer = group.create_group(name)
            layer.attrs["Grouptype"] = "DATASET SCALAR" if name == "Depth" else "DATASET VECTOR"
            layer.attrs["TimeUnits"] = "Seconds"
            layer.attrs["Units"] = unit
            layer.create_dataset("Times", data=np.array([0.0, 3600.0, 7200.0]))
            layer.create_dataset("Active", data=np.ones((3, 81), dtype=np.uint8))
            values = np.ones((3, 100)) if name == "Depth" else np.tile([0.0, 2.0], (3, 100, 1))
            layer.create_dataset("Values", data=values)


def _surfaces(folder: Path) -> None:
    terrain = np.tile([14.0, 13.0, 12.0, 11.0, 10.0, 11.0, 12.0, 13.0, 14.0], (9, 1))
    revised = terrain.copy()
    revised[2, 2] -= 1
    revised[3, 3] += 2
    first = np.full_like(terrain, 13)
    second = first.copy()
    second[:, 5:] += 0.25
    second[1, 1] = 15
    checker = first.copy()
    checker[3, 3] = checker[4, 4] = 15
    second_checker = checker.copy()
    second_checker[6, 1] = second_checker[7, 2] = 15
    depth = np.zeros_like(terrain)
    depth[1:8, 1] = 1
    depth[3:5, 4:6] = 0.4
    seeds = np.zeros_like(terrain)
    seeds[1, 1] = 1
    for name, data in (
        ("seeds", seeds),
        ("depth", depth),
        ("second_checker", second_checker),
        ("checker", checker),
        ("ground", terrain),
        ("revised", revised),
        ("h30", first),
        ("h60", second),
    ):
        with rasterio.open(
            folder / f"{name}.tif",
            "w",
            driver="GTiff",
            width=9,
            height=9,
            count=1,
            crs="EPSG:28350",
            transform=from_origin(500000, 7000090, 10, 10),
            dtype="float64",
        ) as output:
            output.set_band_unit(1, "1" if name == "seeds" else "m")
            output.update_tags(vertical_datum="LOCAL")
            output.write(data, 1)
    fiona = import_module("fiona")
    for name, geom in (
        ("sites", box(500020, 7000010, 500070, 7000080)),
        ("manual", LineString([(500070, 7000035), (500020, 7000035)])),
        ("road", LineString([(500015, 7000045), (500075, 7000045)])),
    ):
        schema = {"geometry": geom.geom_type, "properties": {"Code": "str:20"}}
        with fiona.open(folder / "site.gpkg", "w", driver="GPKG", layer=name, crs="EPSG:28350", schema=schema) as dst:
            dst.write({"geometry": mapping(geom), "properties": {"Code": "DEMO"}})


def make_project(destination: Path) -> None:
    """Write independent format controls on a common 10 m grid, never a solver case."""
    with staged_new_output(destination) as folder:
        folder.mkdir()
        _mesh(folder)
        _surfaces(folder)
        (folder / "audit.toml").write_text(_AUDIT, encoding="utf-8")
        (folder / "placement.toml").write_text(_CONFIG, encoding="utf-8")
        (folder / "alternating_PO.csv").write_text(
            "pulse,Location,Flow\nrun,Time,A\n,0,0\n,1,4\n,2,0\n,3,4\n", encoding="ascii"
        )
        (folder / "later_PO.csv").write_text(
            "pulse,Location,Flow,Flow\nrun,Time,A,B\n,0,0,0\n,1,0,0\n,2,4,4\n,3,0,0\n", encoding="ascii"
        )
        (folder / "pulse_PO.csv").write_text(
            "pulse,Location,Flow,Flow\nrun,Time,A,B\n,0,0,0\n,1,4,0\n,2,0,4\n,3,0,0\n", encoding="ascii"
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path)
    make_project(parser.parse_args().destination)
