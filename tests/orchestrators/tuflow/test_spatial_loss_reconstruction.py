"""Source-level cell-centre reconstruction with the actual PyTUFLOW context."""

from pathlib import Path

import fiona
import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import box, mapping

from ryan_library.functions.tuflow.loss_combinations import ObservedPair, UnresolvedLossCombinationError
from ryan_library.orchestrators.tuflow.rainfall_input_audit import (
    MaterialDefinition,
    RunAudit,
    SelectedInput,
    selected_input_inventory,
)
from ryan_library.orchestrators.tuflow.spatial_loss_reconstruction import group_run_loss_pairs, reconstruct_loss_pairs


def _raster(path: Path, data: list[list[int]]) -> Path:
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=3,
        height=2,
        count=1,
        dtype="int16",
        transform=from_origin(0, 2, 1, 1),
        crs="EPSG:28350",
        nodata=-9999,
    ) as dst:
        dst.write(np.asarray(data, dtype="int16"), 1)
    return path


def _material_polygon(path: Path) -> None:
    with fiona.open(
        path,
        "w",
        driver="ESRI Shapefile",
        schema={"geometry": "Polygon", "properties": {"Material": "int"}},
        crs="EPSG:28350",
    ) as dst:
        dst.write({"geometry": mapping(box(0, 0, 2, 2)), "properties": {"Material": 2}})


def test_reconstruct_nested_context_and_grid_assignment(tmp_path: Path) -> None:
    from pytuflow import TCF

    _material_polygon(tmp_path / "mat.shp")
    _raster(tmp_path / "soil.tif", [[10, 20, 30], [10, 20, 30]])
    active = _raster(tmp_path / "active.tif", [[1, 1, 1], [0, 1, 0]])
    footprint = _raster(tmp_path / "rain.tif", [[1, 1, 0], [0, 1, 0]])
    tcf = tmp_path / "model.tcf"
    tcf.write_text("Geometry Control File == model.tgc\n", encoding="utf-8")
    (tmp_path / "model.tgc").write_text(
        "Set Mat == 1\nRead File == nested.trd\nSet Soil == 10\nRead Grid Soil == soil.tif\n",
        encoding="utf-8",
    )
    (tmp_path / "nested.trd").write_text(
        "If Scenario == DEV\nRead GIS Mat == mat.shp\nElse\nSet Mat == 3\nEnd If\n",
        encoding="utf-8",
    )
    model = TCF(tcf)
    for scenario, material in (("DEV", 2), ("BASE", 3)):
        selected = selected_input_inventory(model.context({"s1": scenario}))
        run = RunAudit(1, str(tcf), (("s1", scenario),), "runs.txt:1", (), (), (), (), selected_inputs=selected)
        result = reconstruct_loss_pairs(run, active, rainfall_footprint=footprint)
        assert result.observed_pairs == (ObservedPair(material, 10, 1), ObservedPair(material, 20, 2))
        assert (result.active_cell_count, result.selected_cell_count) == (4, 3)
        assert all("Read Grid Soil" in pair.soil_source for pair in result.assignment_evidence)


def test_reconstruction_refuses_multilayer_soil(tmp_path: Path) -> None:
    active = _raster(tmp_path / "active.tif", [[1, 1, 1], [0, 1, 0]])
    commands = (
        SelectedInput("Set Mat", "1", "model.tgc", 1, ()),
        SelectedInput("Set Soil Layer 2", "2", "model.tgc", 2, ()),
    )
    run = RunAudit(1, "model.tcf", (), "runs.txt:1", (), (), (), (), selected_inputs=commands)
    with pytest.raises(UnresolvedLossCombinationError, match="soil layer"):
        reconstruct_loss_pairs(run, active)


def test_global_loss_override_cannot_be_grouped_as_no_loss() -> None:
    material = MaterialDefinition(1, 0.0, 0.0, 0.0, "defined")
    selected = (SelectedInput("Global Rainfall Initial Loss", "30", "model.tbc", 1, ()),)
    run = RunAudit(1, "model.tcf", (), "runs.txt:1", (), (material,), (), (), selected_inputs=selected)
    with pytest.raises(UnresolvedLossCombinationError, match="loss overrides"):
        group_run_loss_pairs(run, (ObservedPair(1, -1, 1),))


def test_unresolved_soil_assignment_cannot_be_neutralized() -> None:
    material = MaterialDefinition(1, 0.0, 0.0, 0.0, "defined")
    selected = (SelectedInput("Set Soil", "2", "model.tgc", 1, ()),)
    run = RunAudit(1, "model.tcf", (), "runs.txt:1", (), (material,), (), (), selected_inputs=selected)
    with pytest.raises(UnresolvedLossCombinationError, match="Missing Soil_ID"):
        group_run_loss_pairs(run, (ObservedPair(1, -1, 1),))
