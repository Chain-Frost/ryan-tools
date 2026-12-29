"""Probe a published Ryan Tools wheel against the exact specialist wheel installed by CI."""

from __future__ import annotations

import hashlib
import json
import sys
from importlib import import_module
from importlib.metadata import distribution
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType

# Exercise the legacy entry first, before importing its target directly.
PROBES = {
    "ryan-core": ("functions.engineering_units", "functions.ensemble_statistics", "functions.path_stuff"),
    "ryan-hydrology": ("functions.hydrology.roadway_closure", "functions.hydrology.arr1987.equations"),
    "ryan-crossings": ("functions.floodway.hec23", "classes.culvert.criteria"),
    "ryan-spatial": ("functions.qgis_project", "functions.lidar_processing"),
    "ryan-tuflow": ("classes.tuflow_string_classes", "functions.tuflow.command_plan"),
}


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


def exercise(name: str, api: ModuleType) -> bool:
    """Exercise a small public operation through each legacy import."""
    if name == "ryan-core":
        return api.convert_value(1.25, "km2", "m2") == 1_250_000
    if name == "ryan-hydrology":
        series = api.HydraulicSeries(api.EventIdentity("fixture", "Road"), (0, 1, 2), depth=(0, 1, 0))
        policy = api.TrafficabilityPolicy("depth", 0.5, "depth")
        return api.assess_trafficability(series, policy, max_gap_hours=1).result.total_hours == 1
    if name == "ryan-crossings":
        return api.hec23_manning_roughness(1.0) == 0.0414
    if name == "ryan-spatial":
        with TemporaryDirectory() as root:
            project = Path(root) / "map.qgs"
            return api.local_source_path(project, "./roads.gpkg|layername=roads", provider="ogr") == project.with_name(
                "roads.gpkg"
            )
    if name == "ryan-tuflow":
        parsed = api.TuflowStringParser(file_path=Path("R01_TP12_2.0p_120m_POMM.csv"))
        return parsed.trim_run_code == "R01" and parsed.data_type == "POMM"
    raise ValueError(name)


def main(name: str, wheel: Path) -> None:
    """Run with -I in the specialist runtime job after its normal dependency checks."""
    digest = verify_wheel(name, wheel)
    consumer = distribution("ryan-tools")
    entry = import_module("ryan_library")
    expected = Path(str(consumer.locate_file("ryan_library/__init__.py")))
    if not entry.__file__ or not expected.samefile(entry.__file__):
        msg = f"Ryan Tools did not load from the installed distribution: {entry!r}"
        raise RuntimeError(msg)
    modules = [forwarded(name, suffix) for suffix in PROBES[name]]
    if not exercise(name, modules[0]):
        msg = f"Consumer regression for {name}"
        raise RuntimeError(msg)
    print(f"ryan-tools {consumer.version} passed with {wheel.name} sha256={digest}")


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
