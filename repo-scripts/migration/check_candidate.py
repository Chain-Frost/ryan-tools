"""Probe a published Ryan Tools wheel against the exact specialist wheel installed by CI."""

from __future__ import annotations

import hashlib
import json
import sys
from collections.abc import Callable
from importlib import import_module
from importlib.metadata import distribution
from math import isclose
from pathlib import Path, PureWindowsPath
from tempfile import TemporaryDirectory
from types import ModuleType
from zipfile import ZipFile


def verify_wheel(name: str, wheel: Path) -> str:
    """Refuse an index replacement, an editable install or a different candidate."""
    digest = hashlib.sha256(wheel.read_bytes()).hexdigest()
    origin = json.loads(distribution(name).read_text("direct_url.json") or "{}")
    if origin.get("archive_info", {}).get("hashes", {}).get("sha256") != digest:
        msg = f"Installed {name} does not match {wheel.name} ({digest})"
        raise RuntimeError(msg)
    return digest


def forwarded(name: str, suffix: str) -> ModuleType:
    """Require identity and provenance, even if an unrelated checkout is present."""
    namespace = name.replace("-", "_")
    module = import_module(f"ryan_library.{suffix}")
    target = import_module(f"{namespace}.{suffix}")
    expected = Path(str(distribution(name).locate_file(namespace))) / (suffix.replace(".", "/") + ".py")
    if module is not target or not module.__file__ or not expected.samefile(module.__file__):
        msg = f"Wrong forwarding target for {suffix}: {module!r}"
        raise RuntimeError(msg)
    return module


def _require_equal(label: str, actual: object, expected: object) -> None:
    if actual != expected:
        msg = f"{label}: expected {expected!r}, got {actual!r}"
        raise RuntimeError(msg)


def _require_close(label: str, actual: float, expected: float, *, rel_tol: float = 1e-9) -> None:
    if not isclose(actual, expected, rel_tol=rel_tol):
        msg = f"{label}: expected {expected!r} (relative tolerance {rel_tol:g}), got {actual!r}"
        raise RuntimeError(msg)


def _exercise_units(api: ModuleType) -> None:
    _require_close("area (m²)", api.convert_value(1.25, "km2", "m2"), 1_250_000)
    _require_close("flow (m³/s)", api.convert_value(250, "L/s", "m3/s"), 0.25)


def _exercise_ensemble(api: ModuleType) -> None:
    # A zero weight excludes 5, and the first observation reaching half the weight wins.
    summary = api.summarise_ensemble(
        (8, 2, 5), statistic="weighted_median", weights=(1, 1, 0), representative="nearest_lower"
    )
    _require_equal(
        "weighted median and representative",
        (summary.value, summary.index, summary.count, summary.excluded),
        (2, 1, 2, 1),
    )


def _exercise_paths(api: ModuleType) -> None:
    _require_equal("Windows filename", api.sanitize_windows_filename("Drain: existing?.csv"), "Drain_ existing_.csv")


def _exercise_closure(api: ModuleType) -> None:
    series = api.HydraulicSeries(api.EventIdentity("fixture", "Road"), (0, 1, 2), depth=(0, 1, 0), velocity=(0, -2, 0))
    policy = api.TrafficabilityPolicy("depth_velocity", 1, "Fixture depth-velocity limit", magnitude=True)
    assessment = api.assess_trafficability(series, policy, max_gap_hours=1)
    _require_equal("depth-velocity (m²/s)", assessment.criterion_values, (0, 2, 0))
    result = assessment.result
    _require_equal(
        "closure count, crossings and duration (hours)",
        (result.closure_count, result.first_closure_hours, result.final_reopening_hours, result.total_hours),
        (1, 0.5, 1.5, 1),
    )


def _exercise_arr1987(api: ModuleType) -> None:
    # x = 30 is the geometric midpoint of 10 and 90, so the factor is sqrt(2 * 8).
    factor = api.interpolate(((10, 2), (90, 8)), 30, "log-log", axis_unit="km²")
    _require_close("ARR1987 log-log factor", factor.value, 4)
    _require_equal("ARR1987 interpolation bracket", (factor.lower, factor.upper, factor.axis_unit), (10, 90, "km²"))


def _exercise_hec23(api: ModuleType) -> None:
    # Mild-slope equation 5.2 source vector from the owner tests.
    d50 = api.hec23_overtopping_riprap_d50(
        unit_discharge=0.186,
        slope=0.20,
        uniformity_coefficient=2.1,
        specific_gravity=2.65,
        angle_of_repose_degrees=42.0,
    )
    _require_close("HEC-23 equation 5.2 D50 (m)", d50, 0.09416, rel_tol=2e-3)
    _require_close("HEC-23 Manning n", api.hec23_manning_roughness(0.5**6), 0.0207)


def _exercise_criteria(api: ModuleType) -> None:
    criteria = api.DesignCriteria(maximum_headwater_ratio=1.5, maximum_barrel_count=2)
    _require_equal("culvert limits", (criteria.maximum_headwater_ratio, criteria.maximum_barrel_count), (1.5, 2))
    try:
        api.DesignCriteria(maximum_barrel_count=0)
    except ValueError:
        return
    msg = "culvert criteria accepted a zero maximum barrel count"
    raise RuntimeError(msg)


def _exercise_qgis(api: ModuleType) -> None:
    with TemporaryDirectory() as root:
        project = Path(root) / "map.qgz"
        uri = "./roads.gpkg|layername=roads"
        with ZipFile(project, "w") as archive:
            archive.writestr(
                "map.qgs",
                f"<qgis><projectlayers><maplayer><id>roads-id</id><layername>Roads</layername>"
                f"<provider>ogr</provider><datasource>{uri}</datasource></maplayer></projectlayers></qgis>",
            )
        layers = api.project_layer_sources(project)
        _require_equal(
            "QGZ layer ID, provider and URI",
            [(layer.layer_id, layer.provider, layer.uri) for layer in layers],
            [("roads-id", "ogr", uri)],
        )
        _require_equal(
            "QGIS project-relative source",
            api.local_source_path(project, layers[0].uri, provider="ogr"),
            project.with_name("roads.gpkg"),
        )


def _exercise_lidar(api: ModuleType) -> None:
    with TemporaryDirectory() as root:
        source = Path(root) / "survey.laz"
        output = source.with_suffix(".las")
        points = api.laspy.create(point_format=0)
        points.X = [100, 125]
        points.Y = [200, 175]
        points.Z = [300, 325]
        points.classification = [2, 1]
        points.write(source)
        _require_equal("converted LAS path", api.convert_laz_to_las(source, output, chunk_size=1), output)
        converted = api.laspy.read(output)
        _require_equal("LAS point format", converted.header.point_format.id, 0)
        _require_equal("LAS compression", converted.header.are_points_compressed, False)
        _require_equal(
            "LAS coordinates and classifications",
            (list(converted.X), list(converted.Y), list(converted.Z), list(converted.classification)),
            ([100, 125], [200, 175], [300, 325], [2, 1]),
        )


def _exercise_result_name(api: ModuleType) -> None:
    parsed = api.TuflowStringParser(file_path=Path("R01_TP12_2.0p_120m_POMM.csv"))
    _require_equal("TUFLOW result type and run code", (parsed.data_type, parsed.trim_run_code), ("POMM", "R01"))
    _require_equal(
        "TUFLOW TP, AEP (%) and duration (minutes)",
        (parsed.tp.numeric_value, parsed.aep.numeric_value, parsed.duration.numeric_value),
        (12, 2, 120),
    )


def _exercise_command_plan(api: ModuleType) -> None:
    root = PureWindowsPath("C:/fixtures")
    plan = api.parse_command_plan(
        '-e1 "Wet Season" -s1 Existing "runs/model west.tcf"\n-e1 Dry -s1 Existing "runs/model west.tcf"',
        source=root / "runs.txt",
        initial_directory=root,
        syntax="commands",
    )
    model = root / "runs" / "model west.tcf"
    _require_equal(
        "TUFLOW run order, event/scenario and TCF",
        [(run.index, run.flags, run.tcf) for run in plan.runs],
        [(1, {"e1": "Wet Season", "s1": "Existing"}, model), (2, {"e1": "Dry", "s1": "Existing"}, model)],
    )


PROBES: dict[str, tuple[tuple[str, Callable[[ModuleType], None]], ...]] = {
    "ryan-core": (
        ("functions.engineering_units", _exercise_units),
        ("functions.ensemble_statistics", _exercise_ensemble),
        ("functions.path_stuff", _exercise_paths),
    ),
    "ryan-hydrology": (
        ("functions.hydrology.roadway_closure", _exercise_closure),
        ("functions.hydrology.arr1987.equations", _exercise_arr1987),
    ),
    "ryan-crossings": (
        ("functions.floodway.hec23", _exercise_hec23),
        ("classes.culvert.criteria", _exercise_criteria),
    ),
    "ryan-spatial": (
        ("functions.qgis_project", _exercise_qgis),
        ("functions.lidar_processing", _exercise_lidar),
    ),
    "ryan-tuflow": (
        ("classes.tuflow_string_classes", _exercise_result_name),
        ("functions.tuflow.command_plan", _exercise_command_plan),
    ),
}


def check_consumer(name: str) -> None:
    """Verify installed consumer provenance, legacy identity and specialist behaviour."""
    consumer = distribution("ryan-tools")
    entry = import_module("ryan_library")
    expected = Path(str(consumer.locate_file("ryan_library/__init__.py")))
    if not entry.__file__ or not expected.samefile(entry.__file__):
        msg = f"Ryan Tools did not load from the installed distribution: {entry!r}"
        raise RuntimeError(msg)
    for suffix, exercise in PROBES[name]:
        # Import through the legacy entry before resolving its owner directly.
        module = forwarded(name, suffix)
        try:
            exercise(module)
        except Exception as exc:
            msg = f"Consumer regression for {name} via ryan_library.{suffix}: {exc}"
            raise RuntimeError(msg) from exc


def main(name: str, wheel: Path) -> None:
    """Run with -I in the specialist runtime job after its normal dependency checks."""
    digest = verify_wheel(name, wheel)
    check_consumer(name)
    print(f"ryan-tools {distribution('ryan-tools').version} passed with {wheel.name} sha256={digest}")


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
