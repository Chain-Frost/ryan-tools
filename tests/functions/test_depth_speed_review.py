"""Independent tagged-grid controls for raw depth and speed."""

from dataclasses import replace
from importlib import import_module
from pathlib import Path

import numpy as np
import pytest

from ryan_library.functions.delivery_spatial import assess_depth_speed
from ryan_library.functions.engineering_review import criteria_table, write_review_workbook
from ryan_library.functions.project_criteria import Criterion

TIME = "2026-07-02T09:05:00+08:00"
RULE = Criterion(
    rule_id="Example v2",
    asset="transect",
    metric="depth times speed",
    unit="m2/s",
    operator="<=",
    limit=0.25,
    clause="Synthetic control",
    cases=("zero", "equal", "fast", "dry", "masked"),
)
CELLS = {key: (0, index) for index, key in enumerate(RULE.cases)}


def _pair(root: Path) -> tuple[Path, Path]:
    rio = import_module("rasterio")
    depth, speed = root / "depth.tif", root / "speed.tif"
    for path, unit, values in [(depth, "m", [0, 0.5, 0.025, -999, 2]), (speed, "m/s", [1, 0.5, 20, 3, 0])]:
        with rio.open(
            path,
            "w",
            driver="GTiff",
            width=5,
            height=1,
            count=1,
            crs="EPSG:28350",
            transform=rio.transform.from_origin(300000, 7500000, 2, 2),
            dtype="float64",
            nodata=-999,
        ) as grid:
            grid.write(np.array([values], dtype="float64"), 1)
            grid.update_tags(event="E", instant=TIME, units=unit)
            grid.write_mask(np.array([[255, 255, 255, 255, 0]], dtype="uint8"))
    return depth, speed


def test_coincident_product(tmp_path: Path) -> None:
    pair = _pair(tmp_path)
    result = assess_depth_speed(*pair, RULE, event="E", instant=TIME, cells=CELLS)
    assert [check.status for check in result.checks] == ["pass", "pass", "fail", "unverified", "unverified"]
    assert [c.observation.value for c in result.checks if c.observation] == [0, 0.25, 0.5, None, None]
    write_review_workbook(tmp_path / "review.xlsx", {"Samples": criteria_table([result])})
    with pytest.raises(ValueError, match="schedule"):
        assess_depth_speed(*pair, RULE, event="E", instant=TIME, cells={})
    with pytest.raises(ValueError, match="Invalid cell"):
        assess_depth_speed(*pair, RULE, event="E", instant=TIME, cells={**CELLS, "fast": (0, 5)})
    with pytest.raises(ValueError, match="criterion"):
        assess_depth_speed(*pair, replace(RULE, unit="m"), event="E", instant=TIME, cells=CELLS)


@pytest.mark.parametrize("fault", ["instant", "event", "units", "shift", "scale", "negative", "infinite"])
def test_incompatible_or_invalid(tmp_path: Path, fault: str) -> None:
    depth, speed = _pair(tmp_path)
    rio = import_module("rasterio")
    with rio.open(speed, "r+") as grid:
        if fault == "shift":
            grid.transform = rio.transform.from_origin(300001, 7500000, 2, 2)
        elif fault == "scale":
            grid.scales = (2.0,)
        elif fault in {"negative", "infinite"}:
            grid.write(np.full((1, 5), -1.0 if fault == "negative" else np.inf), 1)
        else:
            grid.update_tags(**{fault: "other"})
    with pytest.raises(ValueError, match=r"matching|aligned|unscaled|Negative|Nonfinite"):
        assess_depth_speed(depth, speed, RULE, event="E", instant=TIME, cells=CELLS)
