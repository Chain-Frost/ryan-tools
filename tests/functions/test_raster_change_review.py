"""Independent paired area and volume controls, including asymmetric coverage."""

from importlib import import_module
from pathlib import Path

import numpy as np
import pytest

from ryan_library.functions.delivery_spatial import raster_change_table
from ryan_library.functions.engineering_review import write_review_workbook


def _grid(
    path: Path,
    values: list[float],
    *,
    datum: str = "AHD",
    unit: str = "m",
    mask: int | None = None,
    shift: float = 0.0,
    scale: float = 1.0,
    crs: str = "EPSG:7850",
) -> Path:
    rio = import_module("rasterio")
    with rio.open(
        path,
        "w",
        driver="GTiff",
        width=3,
        height=len(values) // 3,
        count=1,
        dtype="float32",
        nodata=-9999,
        transform=rio.transform.from_origin(500000 + shift, 7000000, 2, 3),
        crs=crs,
        blockysize=1,
    ) as grid:
        grid.write(np.array(values, dtype="float32").reshape(-1, 3), 1)
        grid.set_band_unit(1, unit)
        grid.scales = (scale,)
        if datum:
            grid.update_tags(vertical_datum=datum)
        if mask is not None:
            # A separate mask deliberately marks the numeric sentinel valid.
            valid = np.full(len(values), 255, dtype="uint8")
            valid[mask] = 0
            grid.write_mask(valid.reshape(-1, 3))
    return path


def test_change_classes_and_coverage(tmp_path: Path) -> None:
    terrain = (
        _grid(tmp_path / "a.tif", [4, 0, 7, -9999, 1, -9999, 3, 2, 1]),
        _grid(tmp_path / "b.tif", [2, 0, 8, 1, -9999, -9999, 4, 1.5, 1]),
    )
    depth = (
        _grid(tmp_path / "before.tif", [0, 0.25, 0.25, 0, 0.5, -9999, 0.25, 0.125, -9999]),
        _grid(tmp_path / "after.tif", [0.25, 0, 0.5, 0, 0.5, 0.25, -9999, 0.25, -9999], mask=4),
    )
    changes = raster_change_table(terrain=terrain, depth=depth, cutoff_m=0.25)
    assert sum(changes["cell_count"]) == 9
    assert sum(changes["area_m2"]) == 54
    assert changes.groupby("extent_change")["area_m2"].sum().to_dict() == {
        "stable_dry": 6,
        "stable_wet": 6,
        "new_wet": 12,
        "new_dry": 6,
        "unknown": 24,
    }
    assert set(changes.loc[changes["extent_change"] == "new_wet", "terrain_change"]) == {"cut"}
    earth = raster_change_table(terrain=terrain).set_index("terrain_change")
    assert earth["signed_volume_m3"].to_dict() == {
        "cut": -15,
        "fill": 12,
        "unchanged": 0,
        "base_only": None,
        "revised_only": None,
        "neither": None,
    }
    assert earth.loc["unchanged", "area_m2"] == 12
    flood = raster_change_table(depth=depth, cutoff_m=0.25)
    assert flood.loc[flood["base_state"] == "wet", "area_m2"].sum() == 24
    assert flood.loc[flood["revised_state"] == "wet", "area_m2"].sum() == 24
    write_review_workbook(tmp_path / "changes.xlsx", {"Paired": changes, "Flood": flood})


def test_reject_incompatible_inputs(tmp_path: Path) -> None:
    values = [0.0, 1.0, 2.0]
    a = _grid(tmp_path / "a.tif", values)
    for revised in (
        _grid(tmp_path / "shift.tif", values, shift=0.01),
        _grid(tmp_path / "crs.tif", values, crs="EPSG:7851"),
        _grid(tmp_path / "feet.tif", values, unit="ft"),
        _grid(tmp_path / "missing.tif", values, datum=""),
        _grid(tmp_path / "datum.tif", values, datum="local"),
        _grid(tmp_path / "scale.tif", values, scale=2),
        _grid(tmp_path / "inf.tif", [0, float("inf"), 3]),
    ):
        with pytest.raises(ValueError, match=r"aligned|metre|datum|Nonfinite"):
            raster_change_table(terrain=(a, revised))
    for cutoff in (None, -1.0, float("nan"), True):
        with pytest.raises(ValueError, match="cutoff"):
            raster_change_table(depth=(a, a), cutoff_m=cutoff)
    negative = _grid(tmp_path / "negative.tif", [-1, 0, 1])
    with pytest.raises(ValueError, match="Negative depth"):
        raster_change_table(depth=(a, negative), cutoff_m=0.25)
