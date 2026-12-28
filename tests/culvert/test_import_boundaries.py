"""Exercise the numerical crossing APIs and their package-level compatibility exports."""

import subprocess
import sys
from pathlib import Path

import pytest


def test_crossing_assessments_run_without_gis_hy8_or_plotting() -> None:
    script = """
import importlib.abc
import sys
from dataclasses import replace
from pathlib import Path

blocked = (
    'geopandas', 'fiona', 'osgeo', 'pyogrio', 'rasterio', 'shapely', 'qgis',
    'run_hy8', 'matplotlib', 'seaborn',
    'ryan_library.functions.culvert.plotting',
    'ryan_library.functions.culvert.tuflow_attributes',
    'ryan_library.functions.culvert.tuflow_engines',
)

class BlockIntegrationImports(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if any(fullname == name or fullname.startswith(name + '.') for name in blocked):
            raise AssertionError(f'Numerical assessment attempted to import {fullname}')

sys.meta_path.insert(0, BlockIntegrationImports())

from ryan_library.classes.floodway import FloodwayFormation, FloodwayFormationZone, FloodwayZone
from ryan_library.functions.culvert import generate_circular_candidates, load_project
from ryan_library.orchestrators.culvert import design_crossing, run_uncertainty_study, solve_crossing_scenario
from ryan_library.orchestrators.floodway import assess_floodway_scenario

project = load_project(Path(sys.argv[1]))
scenario = project.scenarios[0]
template = project.alternatives[0].crossing
candidates = generate_circular_candidates(template, diameters_mm=(1500,), quantities=(3,))
design = design_crossing(candidates, (scenario,), project.design_criteria)
assert design.assessments[0].scenario_results

crossing = project.crossings[0]
study = replace(project.uncertainty_studies[0], scenario_names=(scenario.name,), include_alternatives=False)
assert len(run_uncertainty_study(project, study).evaluations) == study.sample_count

formation = FloodwayFormation('Example', (FloodwayFormationZone(FloodwayZone.DOWNSTREAM_BATTER),))
result = solve_crossing_scenario(crossing, scenario)
assessment = assess_floodway_scenario(result, formation)
assert assessment.hydraulics.total_discharge == scenario.discharge
assert assessment.zone_assessments
"""
    root = Path(__file__).absolute().parents[2]
    result = subprocess.run(
        [sys.executable, "-c", script, str(root / "examples/culvert_project.toml")],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("module", "names"),
    [
        ("plotting", ("plot_longitudinal_profile", "plot_rating_curve", "save_figure")),
        (
            "tuflow_attributes",
            (
                "TuflowCulvertAttributes",
                "inlet_from_mapping",
                "load_tuflow_culvert_attributes",
                "losses_from_mapping",
                "material_from_mapping",
                "parse_culvert_material",
                "resolve_circular_configuration",
                "resolve_tuflow_losses",
            ),
        ),
        (
            "tuflow_engines",
            (
                "CulvertEngine",
                "CulvertEngineResult",
                "TuflowCircularCulvert",
                "solve_tuflow_culvert_forward",
                "solve_tuflow_culvert_inverse",
            ),
        ),
    ],
)
def test_package_reexports_original_objects(module: str, names: tuple[str, ...]) -> None:
    from ryan_library.functions import culvert

    assert set(names) <= set(culvert.__all__)
    assert {module, *names} <= set(dir(culvert))
    first_access = {name: getattr(culvert, name) for name in names}
    implementation = getattr(culvert, module)
    from importlib import import_module

    assert implementation is import_module(f"{culvert.__name__}.{module}")
    assert implementation is import_module(f"ryan_crossings.functions.culvert.{module}")
    for name, obj in first_access.items():
        assert obj is getattr(implementation, name)
        assert obj is getattr(culvert, name)
