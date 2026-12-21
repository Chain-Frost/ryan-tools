"""Create TUFLOW terrain import commands with explicit elevation precedence.

Inputs are declared highest-to-lowest priority. TUFLOW's sequential
Read Grid Zpts layering is low-to-high priority (last takes precedence).
The existing uncropped route reprojects nonmatching sources individually.
The optional crop route only supports matching horizontal CRS and retains
native grids without elevation reprojection.
"""

from __future__ import annotations

import json
import math
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, cast

import rasterio
import rasterio.crs
from rasterio.crs import CRS
from rasterio.enums import Resampling
from rasterio.shutil import copy as raster_copy
from rasterio.vrt import WarpedVRT
from shapely.geometry.base import BaseGeometry

from ....functions.gdal.terrain_mosaic import require_horizontal_crs

if TYPE_CHECKING:
    from ....functions.gdal.terrain_crop import AnalysisBounds


def _crop_bounds(footprint: BaseGeometry, outer_margin_m: float, resolution: float) -> AnalysisBounds:
    from ....functions.gdal.terrain_crop import AnalysisBounds

    if footprint.is_empty or not footprint.is_valid or footprint.geom_type not in {"Polygon", "MultiPolygon"}:
        msg = "Terrain footprint must be a nonempty valid polygon"
        raise ValueError(msg)
    if not math.isfinite(outer_margin_m) or outer_margin_m < 0:
        msg = "Terrain outer margin must be finite and non-negative"
        raise ValueError(msg)
    if not math.isfinite(resolution) or resolution <= 0:
        msg = "Terrain planning resolution must be finite and positive"
        raise ValueError(msg)
    west, south, east, north = footprint.bounds
    # Round outward so every required planning cell is wholly inside the crop.
    # This can retain extra terrain, but cannot reduce the requested margin.
    return AnalysisBounds(
        math.floor((west - outer_margin_m) / resolution) * resolution,
        math.floor((south - outer_margin_m) / resolution) * resolution,
        math.ceil((east + outer_margin_m) / resolution) * resolution,
        math.ceil((north + outer_margin_m) / resolution) * resolution,
    )


def _prepare_terrain(
    *,
    project_dir: Path,
    sources: Sequence[Path],
    target_crs: CRS,
    footprint: BaseGeometry,
    outer_margin_m: float,
    seam_buffer_m: float,
    planning_resolution_m: float,
    max_cells: int,
) -> list[tuple[int, Path]]:
    """Use the shared crop engine; retain native values and low-to-high read order."""
    from ....functions.gdal.terrain_crop import TerrainLayer, build_plan, write_coverage_qa, write_layer

    project_dir = project_dir.absolute()
    bounds = _crop_bounds(footprint, outer_margin_m, planning_resolution_m)
    prepared_dir = project_dir / "terrain" / "prepared"
    if prepared_dir.exists():
        msg = f"Prepared terrain directory already exists: {prepared_dir}"
        raise FileExistsError(msg)
    absolute_sources = [path.absolute() for path in sources]
    if len(set(absolute_sources)) != len(absolute_sources):
        msg = "Duplicate terrain sources are ambiguous for initialiser preparation"
        raise ValueError(msg)
    # Existing crop semantics: later commands override earlier commands.
    layers = [
        TerrainLayer(order, 0, path, None, str(path), "")
        for order, path in enumerate(reversed(absolute_sources), start=1)
    ]
    grid, plan = build_plan(
        layers,
        prepared_dir,
        bounds,
        target_crs.to_string(),
        planning_resolution_m,
        seam_buffer_m,
        max_cells=max_cells,
    )
    prepared_dir.mkdir(parents=True, exist_ok=False)
    for item in plan:
        if not item.omitted:
            write_layer(item, grid, bounds, conservative_native=True)
    qa = write_coverage_qa(prepared_dir, grid, bounds, plan, certify_native=True, relative_to=project_dir)
    if (
        qa["lost_original_planning_cells"]
        or qa["final_uncovered_planning_cells"]
        or qa["uncertified_native_planning_cells"]
        or qa["unpreserved_priority_source_cells"]
    ):
        msg = (
            "Unsafe terrain crop: required native coverage could not be certified; "
            "supply more terrain or refine the planning grid"
        )
        raise ValueError(msg)

    outputs = [
        (len(sources) - item.layer.order + 1, item.output.relative_to(project_dir)) for item in plan if not item.omitted
    ]
    manifest = {
        "footprint_bounds": list(footprint.bounds),
        "outer_margin_m": outer_margin_m,
        "seam_buffer_m": seam_buffer_m,
        "planning_resolution_m": planning_resolution_m,
        "crop_bounds": [bounds.xmin, bounds.ymin, bounds.xmax, bounds.ymax],
        "crs": target_crs.to_string(),
        "coverage_qa": qa,
        "native_resolution_preserved": True,
        "layers": [
            {
                "priority": len(sources) - item.layer.order + 1,
                "source": str(item.layer.source),
                "output": None if item.omitted else str(item.output.relative_to(project_dir)),
                "active_planning_cells": item.active_cells,
                "retained_planning_cells": item.retained_cells,
            }
            for item in plan
        ],
    }
    with (prepared_dir / "terrain_crop_manifest.json").open("x", encoding="utf-8") as output:
        json.dump(manifest, output, indent=2)
    return outputs


def set_model_terrain(  # noqa: C901 - crop and existing uncropped terrain publication share one template
    *,
    project_dir: Path,
    sources: Sequence[Path],
    target_crs: CRS,
    footprint: BaseGeometry | None = None,
    outer_margin_m: float | None = None,
    seam_buffer_m: float = 50.0,
    planning_resolution_m: float = 10.0,
    max_cells: int = 100_000_000,
) -> None:
    """Populate GEOM_01.tgc; an explicit outer margin enables native-grid cropping."""
    if not sources:
        msg = "No terrain sources supplied"
        raise ValueError(msg)
    tgc = project_dir / "model" / "GEOM_01.tgc"
    template = tgc.read_text(encoding="utf-8")
    marker = "! Read GRID Zpts == ..\\terrain\\YOUR_DEM.tif"
    if marker not in template:
        msg = "Expected TUFLOW geometry template terrain marker is missing"
        raise ValueError(msg)
    if outer_margin_m is not None:
        if footprint is None:
            msg = "Terrain crop requires the model footprint"
            raise ValueError(msg)
        outputs = _prepare_terrain(
            project_dir=project_dir,
            sources=sources,
            target_crs=target_crs,
            footprint=footprint,
            outer_margin_m=outer_margin_m,
            seam_buffer_m=seam_buffer_m,
            planning_resolution_m=planning_resolution_m,
            max_cells=max_cells,
        )
        commands = [
            f"Read Grid Zpts == {Path('..') / path} ! terrain priority {rank} (1 = highest)" for rank, path in outputs
        ]
        tgc.write_text(template.replace(marker, "\n".join(commands)), encoding="utf-8")
        return
    prepared_dir = project_dir / "terrain" / "prepared"
    commands: list[str] = []

    for rank, path in reversed(tuple(enumerate(sources, start=1))):
        source = path.absolute()
        with rasterio.open(source) as dem:
            if dem.count != 1 or cast("rasterio.crs.CRS | None", dem.crs) is None:
                msg = f"Cannot use invalid source DEM in TUFLOW geometry: {source}"
                raise ValueError(msg)
            if dem.crs == target_crs:
                input_path = str(source)
            else:
                require_horizontal_crs(dem.crs)
                require_horizontal_crs(target_crs)
                prepared_dir.mkdir(parents=True, exist_ok=True)
                name = f"terrain_priority_{rank:03d}_reprojected.tif"
                output = prepared_dir / name
                if output.exists():
                    raise FileExistsError(output)
                with WarpedVRT(
                    dem,
                    crs=target_crs,
                    resampling=Resampling.bilinear,
                    nodata=-9999.0,
                    APPLY_VERTICAL_SHIFT="NO",
                    MULT_FACTOR_VERTICAL_SHIFT="1",
                ) as vrt:
                    raster_copy(vrt, output, driver="GTiff", compress="deflate", BIGTIFF="IF_SAFER")
                with rasterio.open(output) as reprojected:
                    if reprojected.crs != target_crs or reprojected.count != 1:
                        msg = f"Invalid reprojected source DEM: {output}"
                        raise ValueError(msg)
                input_path = str(Path("..") / "terrain" / "prepared" / name)
        if "|" in input_path or "\n" in input_path:
            msg = "Terrain paths cannot contain TUFLOW field separators or newlines"
            raise ValueError(msg)
        commands.append(f"Read Grid Zpts == {input_path} ! terrain priority {rank} (1 = highest)")

    tgc.write_text(template.replace(marker, "\n".join(commands)), encoding="utf-8")
