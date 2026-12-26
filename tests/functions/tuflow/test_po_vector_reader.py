"""Qualify the installed PyTuflow XMDF backend using constructed values."""

from __future__ import annotations

import csv
import runpy
from importlib import import_module
from math import hypot
from pathlib import Path
from typing import TYPE_CHECKING, Protocol, cast

import fiona
import numpy as np
import pytest
from pyproj import CRS
from shapely.geometry import LineString, Point, box, mapping, shape

from ryan_library.functions.tuflow.po_audit import AuditCriteria
from ryan_library.functions.tuflow.po_vector_reader import PoVectorReaderError, open_po_vector_reader
from ryan_library.orchestrators.tuflow.po_audit import run_po_audit
from ryan_library.orchestrators.tuflow.po_placement import run_po_placement
from ryan_library.orchestrators.tuflow.po_placement_config import LayerSource, PoAuditLayer, read_po_config

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from contextlib import AbstractContextManager

    from numpy.typing import NDArray


class _H5Group(Protocol):
    @property
    def attrs(self) -> dict[str, str]: ...

    def create_group(self, name: str) -> _H5Group: ...

    def create_dataset(self, name: str, *, data: object) -> object: ...


class _H5File(Protocol):
    def __call__(self, path: Path, mode: str) -> AbstractContextManager[_H5Group]: ...


_CRS = CRS.from_epsg(28350)
_FIRST = (300001.0, 6170007.0)
_SECOND = (300009.0, 6170013.0)
_OUTSIDE = (300021.0, 6170022.0)
_NATIVE_SECONDS = (0.0, 200.0, 400.0, 601.0, 801.0, 1001.0)
_ROTATED_MESH = """\
MESH2D 300000 6170000 36.8698976458 1 2 10 10
MESHNAME "PO reader synthetic"
E4Q 1 1 2 5 4 1
E4Q 2 2 3 6 5 1
ND 1 300000 6170000 12
ND 2 300008 6170006 13
ND 3 300016 6170012 14
ND 4 299994 6170008 13
ND 5 300002 6170014 14
ND 6 300010 6170020 15
"""


def _write_group(
    folder: _H5Group,
    name: str,
    values: NDArray[np.float64],
    active: list[tuple[int, ...]],
    *,
    seconds: tuple[float, ...],
    units: str,
) -> None:
    group = folder.create_group(name)
    group.attrs["Grouptype"] = "DATASET VECTOR" if values.ndim == 3 else "DATASET SCALAR"
    group.attrs["TimeUnits"] = "Seconds"
    group.attrs["Units"] = units
    group.create_dataset("Times", data=np.array(seconds, dtype=np.float64))
    group.create_dataset("Values", data=values)
    group.create_dataset("Active", data=np.array(active, dtype=np.uint8))


def _write_inputs(
    tmp_path: Path,
    *,
    unit_flow: bool = True,
    scalar_velocity: bool = False,
    maxima_only: bool = False,
    depth_seconds: tuple[float, ...] = _NATIVE_SECONDS,
    wrong_active_dimensions: bool = False,
) -> tuple[Path, Path]:
    for module in ("h5py", "pytuflow", "pyvista"):
        pytest.importorskip(module)

    mesh = tmp_path / "synthetic.2dm"
    mesh.write_text(_ROTATED_MESH, encoding="ascii")
    xmdf = tmp_path / "synthetic.xmdf"
    components = [(-1.0, 2.0), (2.0, -3.0), (1.0, -2.0), (-2.0, 3.0), (float("nan"), 3.0), (0.0, 0.0)]
    velocity = np.array([[pair] * 6 for pair in components], dtype=np.float64)
    active: list[tuple[int, ...]] = [(1, 1), (1, 1), (1, 1), (1, 1), (1, 1), (1, 1)]
    if unit_flow:
        active[1] = (1, 0)  # vector group marks the second cell inactive
    depth_active: list[tuple[int, ...]] = [(1, 1), (1, 1), (0, 1), (1, 1), (1, 1), (1, 1)]
    if wrong_active_dimensions:
        depth_active = [(1, 1, 1)] * len(_NATIVE_SECONDS)
    depth = np.array([[value] * 6 for value in (1.0, 2.0, 1.5, 2.5, 2.0, 0.0)], dtype=np.float64)

    h5_file = cast(_H5File, import_module("h5py").File)
    with h5_file(xmdf, "w") as file:
        file.create_dataset("File Type", data=np.asarray([b"XMDF"]))
        temporal = file.create_group("Mesh/Temporal")
        _write_group(temporal, "Depth", depth, depth_active, seconds=depth_seconds, units="m")
        if maxima_only:
            maximums = file.create_group("Mesh/Maximums")
            _write_group(maximums, "Velocity", velocity[:1], active[:1], seconds=(0.0,), units="m/s")
        else:
            speed_or_components = (
                np.array([[hypot(*pair)] * 6 for pair in components], dtype=np.float64) if scalar_velocity else velocity
            )
            _write_group(temporal, "Velocity", speed_or_components, active, seconds=_NATIVE_SECONDS, units="m/s")
        if unit_flow:
            _write_group(temporal, "Unit Flow", 2.0 * velocity, active, seconds=_NATIVE_SECONDS, units="m^2/s")
    return xmdf, mesh


def test_signed_unit_flow_selection_projected_axes_and_distinct_native_cells(tmp_path: Path) -> None:
    xmdf, mesh = _write_inputs(tmp_path)
    original = (xmdf.read_bytes(), mesh.read_bytes())
    with open_po_vector_reader(xmdf, mesh, time=0.0, result_crs=_CRS) as reader:
        assert reader.vector_source == "unit flow"
        assert reader.vector_units == "m^2/s"
        assert reader.time_units == "h"
        assert reader.crs == _CRS
        assert reader.cell_count == 2
        assert reader.bounds == (299994.0, 6170000.0, 300016.0, 6170020.0)
        assert reader.support_id(*_FIRST) == reader.support_id(300002.0, 6170007.0) == 0
        assert reader.support_id(*_SECOND) == 1
        assert reader.support_id(*_OUTSIDE) is None
        assert reader.sample(*_FIRST) == pytest.approx((-2.0, 4.0, 1.0))
        assert reader.sample(*_OUTSIDE) is None
    assert (xmdf.read_bytes(), mesh.read_bytes()) == original
    with pytest.raises(PoVectorReaderError, match="closed"):
        reader.sample(*_FIRST)


def test_mismatched_native_wet_flags_and_nonfinite_values_are_missing(tmp_path: Path) -> None:
    xmdf, mesh = _write_inputs(tmp_path)
    with open_po_vector_reader(xmdf, mesh, time=200.0 / 3600, result_crs=_CRS) as reader:
        assert reader.sample(*_FIRST) == pytest.approx((4.0, -6.0, 2.0))
        assert reader.support_id(*_SECOND) == 1
        assert reader.sample(*_SECOND) is None
    with open_po_vector_reader(xmdf, mesh, time=400.0 / 3600, result_crs=_CRS) as reader:
        assert reader.support_id(*_FIRST) == 0
        assert reader.sample(*_FIRST) is None
        assert reader.sample(*_SECOND) == pytest.approx((2.0, -4.0, 1.5))
    with open_po_vector_reader(xmdf, mesh, time=801.0 / 3600, result_crs=_CRS) as reader:
        assert reader.sample(*_FIRST) is None
    with open_po_vector_reader(xmdf, mesh, time=1001.0 / 3600, result_crs=_CRS) as reader:
        assert reader.sample(*_FIRST) == (0.0, 0.0, 0.0)


def test_actual_irregular_time_and_velocity_fallback(tmp_path: Path) -> None:
    xmdf, mesh = _write_inputs(tmp_path, unit_flow=False)
    time = 601.0 / 3600
    with open_po_vector_reader(xmdf, mesh, time=time, result_crs=_CRS) as reader:
        assert reader.time == time
        assert reader.vector_source == "velocity"
        assert reader.vector_units == "m/s"
        assert reader.sample(*_FIRST) == pytest.approx((-2.0, 3.0, 2.5))
    with (
        pytest.raises(PoVectorReaderError, match=r"no exact result.*0\.16694444444444445"),
        open_po_vector_reader(xmdf, mesh, time=600.0 / 3600, result_crs=_CRS),
    ):
        pytest.fail("The regularized time must be rejected.")


def test_depth_time_must_match_independently(tmp_path: Path) -> None:
    different_depth_times = (*_NATIVE_SECONDS[:3], 601.01, *_NATIVE_SECONDS[4:])
    xmdf, mesh = _write_inputs(tmp_path, depth_seconds=different_depth_times)
    with (
        pytest.raises(PoVectorReaderError, match="'depth' has no exact result"),
        open_po_vector_reader(xmdf, mesh, time=601.0 / 3600, result_crs=_CRS),
    ):
        pytest.fail("A different depth timestamp must be rejected.")


@pytest.mark.parametrize("maxima_only", [False, True])
def test_scalar_speed_and_maximum_vectors_are_unsupported(tmp_path: Path, *, maxima_only: bool) -> None:
    xmdf, mesh = _write_inputs(tmp_path, unit_flow=False, scalar_velocity=True, maxima_only=maxima_only)
    with (
        pytest.raises(PoVectorReaderError, match="no temporal signed"),
        open_po_vector_reader(xmdf, mesh, time=0.0, result_crs=_CRS),
    ):
        pytest.fail("A temporal signed vector is required.")


def test_incompatible_2dm_dimensions_are_refused(tmp_path: Path) -> None:
    xmdf, mesh = _write_inputs(tmp_path, wrong_active_dimensions=True)
    with (
        pytest.raises(PoVectorReaderError, match="Could not open the XMDF/2DM snapshot"),
        open_po_vector_reader(xmdf, mesh, time=0.0, result_crs=_CRS),
    ):
        pytest.fail("Active flag dimensions must match the supplied 2DM.")


def test_other_backends_and_non_projected_crs_are_refused(tmp_path: Path) -> None:
    mesh, nc, xmdf = (tmp_path / f"source.{suffix}" for suffix in ("2dm", "nc", "xmdf"))
    for path in (mesh, nc, xmdf):
        path.touch()
    with (
        pytest.raises(PoVectorReaderError, match=r"one \.xmdf result"),
        open_po_vector_reader(nc, mesh, time=0.0, result_crs=_CRS),
    ):
        pytest.fail("An unqualified format must be rejected.")
    with (
        pytest.raises(PoVectorReaderError, match="projected in metres"),
        open_po_vector_reader(xmdf, mesh, time=0.0, result_crs=CRS.from_epsg(4326)),
    ):
        pytest.fail("The sampling frame must be projected in metres.")


def test_pinned_reader_to_native_gis_candidate_and_qa(tmp_path: Path) -> None:
    xmdf, mesh = _write_inputs(tmp_path)
    channels = tmp_path / "inputs.gpkg"
    anchor_x, anchor_y = 299999.2, 6170009.4
    extent = box(anchor_x - 4, anchor_y - 4, anchor_x + 11, anchor_y + 4)
    with fiona.open(
        channels,
        mode="w",
        driver="GPKG",
        layer="channel_extents",
        crs_wkt=_CRS.to_wkt(),
        schema={"geometry": "Polygon", "properties": {"site": "str"}},
    ) as layer:
        layer.write({"geometry": mapping(extent), "properties": {"site": "scope-1"}})
    with fiona.open(
        channels,
        mode="w",
        driver="GPKG",
        layer="reporting_points",
        crs_wkt=_CRS.to_wkt(),
        schema={"geometry": "Point", "properties": {"site": "str", "station": "str"}},
    ) as layer:
        layer.write(
            {"geometry": mapping(Point(anchor_x, anchor_y)), "properties": {"site": "scope-1", "station": "P1"}}
        )
        layer.write(
            {"geometry": mapping(Point(anchor_x + 30, anchor_y)), "properties": {"site": "scope-1", "station": "P2"}}
        )
    config_file = tmp_path / "trial.toml"
    config_file.write_text(
        """
project_root = "."
run_id = "synthetic_projected_rotated"
xmdf = "synthetic.xmdf"
mesh = "synthetic.2dm"
project_crs = "EPSG:28350"
result_crs = "EPSG:28350"
time_hours = 0.0
confirm_result_si = true
channel_id_field = "site"
station_mode = "points"
station_id_field = "station"
station_channel_field = "site"
output_directory = "trial"
output_layer = "2d_po_TEST_L"
prefix = "TEST"
criteria_rationale = "Only the two distinct 10 m synthetic support faces contain data."

[channels]
path = "inputs.gpkg"
layer = "channel_extents"
[stations]
path = "inputs.gpkg"
layer = "reporting_points"
[criteria]
radius_m = 10.0
spacing_m = 10.0
cell_size_m = 10.0
min_depth_m = 0.1
min_vector_magnitude = 0.1
min_coverage = 1.0
min_coherence = 1.0
min_samples = 2
min_crossing_cells = 1.0
geometry_tolerance_m = 0.0001
""",
        encoding="ascii",
    )
    inputs = (xmdf, mesh, channels, config_file)
    original = [path.read_bytes() for path in inputs]
    config = read_po_config(config_file)
    trial = run_po_placement(config)
    assert trial.counts == {"accepted": 1, "rejected": 1}
    assert not config.output_directory.exists()
    report = run_po_placement(config, write=True)
    assert report.candidate is not None
    assert report.qa is not None
    assert report.register is not None
    assert report.manifest is not None
    assert report.register.read_text(encoding="utf-8").splitlines()[1] == "scope-1,P1,TEST_001"
    assert report.read_gis_po == f"Read GIS PO == {report.candidate} >> 2d_po_TEST_L"
    with fiona.open(report.candidate, mode="r", layer="2d_po_TEST_L") as layer:
        wkt = layer.crs_wkt
        assert wkt is not None
        assert CRS.from_wkt(wkt) == _CRS
        assert layer.schema["geometry"] == "LineString"
        assert tuple(layer.schema["properties"].items()) == (
            ("Type", "str:20"),
            ("Label", "str:30"),
            ("Comment", "str:250"),
        )
        assert len(layer) == 1
        record = next(iter(layer))
        assert record.properties["Type"] == "Q_"
        assert record.properties["Label"] == "TEST_001"
        assert record.geometry is not None
        line = shape(record.geometry)
        assert isinstance(line, LineString)
        start, end = line.coords[0], line.coords[-1]
        assert start == pytest.approx((anchor_x - 4, anchor_y - 2), abs=1e-6, rel=0)
        assert end == pytest.approx((anchor_x + 8, anchor_y + 4), abs=1e-6, rel=0)
        # For observed downstream (-2, 4), the exported left-normal is positive
        # and the tangent has zero dot product with the original signed vector.
        dx, dy = end[0] - start[0], end[1] - start[1]
        assert -2 * dx + 4 * dy == pytest.approx(0, abs=1e-6)
        assert 2 * dy + 4 * dx == pytest.approx(hypot(dx, dy) * hypot(-2, 4), abs=1e-6)
    with fiona.open(report.qa, mode="r", layer="stations") as layer:
        stations = {feature.properties["station_id"]: feature for feature in layer}
        assert stations.keys() == {"P1", "P2"}
        assert stations["P1"].properties["contributing_cells"] == 2
        assert stations["P2"].properties["reason"] == "station_outside_or_on_site_boundary"
    assert fiona.listlayers(report.qa) == ["stations", "directions"]
    assert [path.read_bytes() for path in inputs] == original


def test_native_xmdf_audit_preserves_manual_and_proposed_order(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    xmdf, mesh = _write_inputs(tmp_path)
    inputs = tmp_path / "audit_inputs.gpkg"
    geometry = LineString([(300000, 6170007), (300004, 6170007)])
    for layer_name, oriented in (("manual", geometry), ("proposed", geometry.reverse())):
        with fiona.open(
            inputs,
            mode="w",
            driver="GPKG",
            layer=layer_name,
            crs_wkt=_CRS.to_wkt(),
            schema={"geometry": "LineString", "properties": {"Label": "str", "Type": "str"}},
        ) as output:
            for kind in ("Q_", "V_"):
                output.write({"geometry": mapping(oriented), "properties": {"Label": "=SITE_001", "Type": kind}})
    original = (xmdf.read_bytes(), mesh.read_bytes(), inputs.read_bytes())
    destination = tmp_path / "audit"
    report = run_po_audit(
        xmdf,
        mesh,
        result_crs=_CRS,
        confirm_result_si=True,
        times_hours=(601.0 / 3600, 0, 200.0 / 3600),
        layers=(
            PoAuditLayer(LayerSource(inputs, "manual"), "existing"),
            PoAuditLayer(LayerSource(inputs, "proposed"), "proposed"),
        ),
        criteria=AuditCriteria(1, 0.1, 1.0, 0.5),
        output_directory=destination,
    )
    assert report.vector_source == "unit flow"
    assert report.vector_units == "m^2/s"
    manual, proposed = report.sections
    assert manual.summary is not None
    assert proposed.summary is not None
    assert [snap.section.net_m3s for snap in manual.summary.snapshots] == pytest.approx([16, -24, 24])
    assert [snap.section.net_m3s for snap in proposed.summary.snapshots] == pytest.approx([-16, 24, -24])
    assert manual.summary.representative is not None
    assert manual.summary.representative.time_hours == pytest.approx(200.0 / 3600)
    assert manual.summary.representative.section.wet_faces == 1
    assert len(manual.summary.sign_change_observations) == 2
    with fiona.open(destination / "po_audit.gpkg", layer="sections") as result:
        features = list(result)
        assert [feature.properties["role"] for feature in features] == ["existing", "proposed"]
        assert all(feature.properties["status"] == "review_required" for feature in features)
        reopened = features[1].geometry
        assert reopened is not None
        assert shape(reopened).equals_exact(geometry.reverse(), tolerance=1e-9)
    with (destination / "po_audit_snapshots.csv").open(encoding="utf-8", newline="") as stream:
        observations = list(csv.DictReader(stream))
        assert len(observations) == 6
        assert {row["line_id"] for row in observations} == {"'=SITE_001"}
    style = (destination / "po_audit.qml").read_text(encoding="utf-8")
    assert 'attr="status"' in style
    assert 'value="review_required"' in style
    assert (destination / "manifest.json").is_file()
    assert (xmdf.read_bytes(), mesh.read_bytes(), inputs.read_bytes()) == original

    config = tmp_path / "audit.toml"
    contents = """\
xmdf = "synthetic.xmdf"
mesh = "synthetic.2dm"
confirm_result_si = true
result_crs = "EPSG:28350"
times_hours = [0.0, 0.16694444444444445]
output_directory = "cli_audit"

[[layers]]
path = "audit_inputs.gpkg"
layer = "manual"
role = "existing"

[[layers]]
path = "audit_inputs.gpkg"
layer = "proposed"
role = "proposed"

[criteria]
max_step_m = 1
min_depth_m = 0.1
min_coverage = 1
significant_flow_m3s = 0.5
"""
    config.write_text(contents, encoding="utf-8")
    cli_path = Path(__file__).absolute().parents[3] / "ryan-scripts/TUFLOW-python/po_and_timeseries/place_2d_po.py"
    cli = cast("Callable[[Sequence[str]], int]", runpy.run_path(str(cli_path))["cli"])
    arguments = ("--audit", "--config", str(config), "--no-pause")
    assert cli((*arguments, "--no-write")) == 0
    assert "Preview complete" in capsys.readouterr().out
    cli_output = tmp_path / "cli_audit"
    assert not cli_output.exists()
    assert cli((*arguments, "--write")) == 0
    assert (cli_output / "po_audit.gpkg").is_file()
    published = (cli_output / "manifest.json").read_bytes()
    assert cli((*arguments, "--write")) == 1
    assert (cli_output / "manifest.json").read_bytes() == published

    config.write_text(contents.replace("confirm_result_si = true", "confirm_result_si = false"), encoding="utf-8")
    assert cli(arguments) == 1
    assert "confirm_result_si = true is required" in capsys.readouterr().err
