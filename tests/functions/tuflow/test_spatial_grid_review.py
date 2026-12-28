"""Analytical support, group geometry and ranking controls."""

import json
from pathlib import Path
from typing import Any

import fiona
import numpy as np
import pytest
import rasterio
from numpy.typing import NDArray
from rasterio.transform import from_origin
from shapely.geometry import shape

from ryan_library.functions.tuflow.grid_review import review_grids
from ryan_library.functions.tuflow.spatial_grid_review import (
    AnomalyReview,
    TerrainReview,
    WetReview,
    review_spatial_grids,
)


def _grid(path: Path, data: NDArray[np.float64], *, shift: float = 0.0, crs: str = "EPSG:28350") -> Path:
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        dtype="float64",
        width=data.shape[1],
        height=data.shape[0],
        count=1,
        transform=from_origin(500000 + shift, 7000000, 10, 10),
        crs=crs,
        nodata=-9999,
    ) as target:
        target.write(data, 1)
        target.write_mask(data != -8888)
    return path


def _anomalies(tmp_path: Path) -> list[Path]:
    baseline = _grid(tmp_path / "baseline.tif", np.zeros((8, 260)))
    reviews: list[Path] = []
    for index in range(3):
        values = np.zeros((8, 260))
        values[2, 255] = 2 + index
        values[2, 256] = -5 if index == 0 else 0
        values[3, 256] = 7 if index < 2 else 0
        values[4, 256] = 8 if index < 2 else -8888
        values[5, 257] = 2 if index == 1 else 0
        values[6, 256] = -9999 if index == 1 else 1
        source = _grid(tmp_path / f"variant-{index}.tif", values)
        folder = tmp_path / f"review-{index}"
        review_grids([baseline, source], folder, mode="difference", limit=1, unit="m")
        reviews.append(folder / "review.tif")
    return reviews


def _receipt(folder: Path) -> dict[str, Any]:
    result: dict[str, Any] = json.loads((folder / "evidence.json").read_text(encoding="utf-8"))
    return result


def _read_bands(folder: Path) -> dict[str | None, NDArray[np.float64]]:
    with rasterio.open(folder / "spatial.tif") as source:
        return dict(zip(source.descriptions, source.read(), strict=True))


def test_anomaly_groups_distinguish_complete_and_missing_temporal_evidence(tmp_path: Path) -> None:
    reviews = _anomalies(tmp_path)
    folder = tmp_path / "out"

    assert review_spatial_grids(folder, anomalies=AnomalyReview(reviews, (0, 2, 4), "s")) == 2
    bands = _read_bands(folder)
    locations = [(2, 255), (2, 256), (3, 256), (4, 256), (5, 257), (6, 256)]
    for band, expected in {
        "anomaly_group": [1, 1, 1, 1, 2, 0],
        "anomaly_occurrences": [3, 1, 2, 2, 1, 0],
        "anomaly_valid_grids": [3, 3, 3, 2, 3, 2],
        "anomaly_class": [3, 1, 2, 4, 1, 4],
        "anomaly_peak_absolute_score": [4, 5, 7, 8, 2, 1],
    }.items():
        assert [bands[band][row, col] for row, col in locations] == expected
    assert _receipt(folder)["reviews"]["anomaly"]["time_steps"] == [0, 2, 4]

    with fiona.open(folder / "findings.gpkg", layer="findings") as findings:
        assert findings.crs.to_epsg() == 28350
        first, second = list(findings)
        assert first.properties["rank"] == 1
        assert first.properties["group_id"] == 1
        assert first.properties["status"] == "mixed"
        assert first.properties["cells"] == 4
        assert first.properties["area_m2"] == 400
        assert first.properties["peak_value"] == 8
        assert first.geometry is not None
        assert shape(first.geometry.__geo_interface__).area == 400
        assert json.loads(str(first.properties["evidence"])) == {
            "single_occurrence_cells": 1,
            "repeated_below_minimum_cells": 1,
            "persistent_cells": 1,
            "incomplete_support_cells": 1,
        }
        assert second.properties["status"] == "single_occurrence"

    relaxed = tmp_path / "relaxed"
    review_spatial_grids(relaxed, anomalies=AnomalyReview(reviews, (1, 2, 4), "s", minimum_occurrences=2))
    assert _read_bands(relaxed)["anomaly_class"][3:5, 256].tolist() == [3, 4]


def test_consolidates_wet_and_terrain_findings_with_supported_and_uncertain_areas(tmp_path: Path) -> None:
    reviews = _anomalies(tmp_path)
    depth = np.zeros((8, 260))
    depth[1, 1:4] = [1, 1, 2]  # Connected to the supplied wet reference.
    depth[4, 3:5] = [2, 3]  # Fully surrounded by explicit dry cells.
    depth[4, 7] = 1
    depth[4, 8:10] = -9999  # Can connect to a seed across missing depth support.
    depth[6, 2] = 1  # The reference is unknown here.
    depth[0, 5] = 2  # Can connect outside the grid.
    depth[6, 6:8] = [1, -8888]  # A missing cell surrounded by known dry does not connect.
    depth[3, 20] = 0.5  # Exactly at the wet threshold.
    ref = np.zeros_like(depth)
    ref[1, 1] = ref[4, 9] = 1
    ref[6, 2] = -9999
    terrain = np.zeros_like(depth)
    terrain[3:6, 2] = 2  # One-cell ridge adjacent to one disconnected wet cell.
    terrain[2, 20] = 1  # Exactly at the terrain threshold.
    terrain[2, 30:32] = [-9999, 3]  # The column contrast lacks support.
    terrain[1, 31] = -9999  # The row contrast also lacks support.
    wet = WetReview(_grid(tmp_path / "depth.tif", depth), _grid(tmp_path / "seed.tif", ref), "m", 0.5)
    ground = TerrainReview(_grid(tmp_path / "terrain.tif", terrain), "m", 1)
    folder = tmp_path / "out"

    assert review_spatial_grids(folder, anomalies=AnomalyReview(reviews, (1, 2, 4), "s"), wet=wet, terrain=ground) == 8
    bands = _read_bands(folder)
    assert bands["wet_class"][1, 1:4].tolist() == [1, 1, 1]
    assert bands["wet_class"][4, 3:5].tolist() == [2, 2]
    assert bands["wet_class"][4, 7] == bands["wet_class"][6, 2] == bands["wet_class"][0, 5] == 3
    assert bands["wet_class"][6, 6] == 2
    assert np.isnan(bands["wet_class"][4, 8:10]).all()
    assert bands["wet_class"][3, 20] == 0
    np.testing.assert_array_equal(bands["terrain_column_rise"][3:6, 2], [2, 2, 2])
    assert bands["terrain_group"][2, 20] == 0
    assert np.isnan(bands["terrain_group"][2, 31])
    with fiona.open(folder / "findings.gpkg", layer="findings") as findings:
        features = [dict(feature.properties) for feature in findings]
    assert [feature["rank"] for feature in features] == list(range(1, 9))
    assert [feature["cells"] for feature in features] == [4, 3, 2, 1, 1, 1, 1, 1]
    assert features[1]["kind"] == "terrain"
    assert features[1]["peak_value"] == 2
    assert json.loads(str(features[1]["evidence"])) == {"on_or_next_to_disconnected_wet_cells": 1}
    assert features[2]["kind"] == "wet"
    assert features[2]["status"] == "disconnected"
    assert features[2]["peak_value"] == 3


def test_fails_closed_for_misalignment_unknown_reference_and_duplicate_review(tmp_path: Path) -> None:
    depth = _grid(tmp_path / "depth.tif", np.ones((3, 3)))
    reference = _grid(tmp_path / "reference.tif", np.ones((3, 3)), shift=0.01)
    folder = tmp_path / "out"
    with pytest.raises(ValueError, match="exactly aligned"):
        review_spatial_grids(folder, wet=WetReview(depth, reference, "m", 0))
    reference = _grid(tmp_path / "seed.tif", np.zeros((3, 3)))
    with pytest.raises(ValueError, match="wet reference cell"):
        review_spatial_grids(folder, wet=WetReview(depth, reference, "m", 0))
    review = _anomalies(tmp_path)[0]
    with pytest.raises(ValueError, match="Repeated source"):
        review_spatial_grids(folder, anomalies=AnomalyReview([review, review], (1, 2), "s"))
    assert not folder.exists()


def test_empty_findings_and_existing_destination(tmp_path: Path) -> None:
    terrain = _grid(tmp_path / "terrain.tif", np.zeros((3, 3)), crs="EPSG:2263")
    folder = tmp_path / "out"
    settings = TerrainReview(terrain, "m", 0)
    assert review_spatial_grids(folder, terrain=settings) == 0
    assert _receipt(folder)["projected_cell_area_m2"] == pytest.approx(100 * (1200 / 3937) ** 2)
    with fiona.open(folder / "findings.gpkg", layer="findings") as findings:
        assert len(findings) == 0
    with pytest.raises(FileExistsError):
        review_spatial_grids(folder, terrain=settings)
