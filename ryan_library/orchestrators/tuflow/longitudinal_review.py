"""Publish reproducible hydraulic and terrain-only longitudinal profile reviews."""

from __future__ import annotations

# Rasterio, GeoPandas and Matplotlib expose incomplete third-party typing.
# pyright: reportUnknownArgumentType=false, reportUnknownMemberType=false, reportUnknownVariableType=false
import csv
import json
from collections.abc import Iterable, Sequence
from contextlib import ExitStack
from dataclasses import dataclass
from importlib.metadata import PackageNotFoundError, version
from math import isfinite
from pathlib import Path
from typing import Any, cast

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from rasterio.crs import CRS
from shapely.geometry import LineString
from shapely.geometry.base import BaseGeometry

from ...functions.file_publication import staged_new_output
from ...functions.floodway.hydraulics import GRAVITATIONAL_ACCELERATION, velocity_head
from ...functions.gdal.profiling import FloatArray, SamplingMethod, sample_raster_along_line
from ...functions.hydrology.road_profile import road_sags
from .water_level_profiles import resolve_profile_layer_name, split_profile_line


@dataclass(frozen=True, slots=True)
class ProfileCase:
    """Water elevation and optional contemporaneous speed for one named case."""

    name: str
    water_level: Path
    concurrent_speed: Path | None = None


@dataclass(frozen=True, slots=True)
class _ProfileInput:
    crs: CRS
    cell_spacing_m: float


def _inspect_raster(path: Path, *, vertical_datum: str, speed: bool = False) -> _ProfileInput:
    with rasterio.open(path) as dataset:
        # Rasterio's stubs currently omit the None returned for unreferenced rasters.
        crs = cast("CRS | None", dataset.crs)
        transform = dataset.transform
        if (
            crs is None
            or not crs.is_projected
            or crs.linear_units_factor[1] != 1.0
            or transform.b != 0
            or transform.d != 0
            or transform.a <= 0
            or transform.e >= 0
            or not all(isfinite(coefficient) for coefficient in transform)
            or dataset.count != 1
        ):
            msg = f"{path}: expected a north-up single-band raster in projected metres"
            raise ValueError(msg)
        allowed_units = (None, "m/s") if speed else (None, "m")
        if (
            dataset.units[0] not in allowed_units
            or dataset.scales != (1.0,)
            or dataset.offsets != (0.0,)
            or np.dtype(dataset.dtypes[0]).kind not in "iuf"
        ):
            msg = f"{path}: expected unscaled, real values in {allowed_units[1]}"
            raise ValueError(msg)
        tag = (dataset.tags().get("vertical_datum") or "").strip()
        if not speed and tag and tag != vertical_datum:
            msg = f"{path}: stored vertical datum {tag!r} differs from declared {vertical_datum!r}"
            raise ValueError(msg)
        return _ProfileInput(crs=crs, cell_spacing_m=min(transform.a, -transform.e))


def _read_lines(path: Path, layer: str, id_field: str, crs: CRS) -> list[tuple[str, LineString]]:
    lines = gpd.read_file(path, layer=layer)
    if lines.empty or id_field not in lines or lines.crs is None:
        msg = f"{path}:{layer} requires geometry with a defined CRS and a populated {id_field!r} attribute"
        raise ValueError(msg)
    projected = lines.to_crs(crs.to_wkt())
    profiles: list[tuple[str, LineString]] = []
    keys: set[str] = set()
    for raw_id, raw_geometry in zip(projected[id_field], projected.geometry, strict=True):
        identifier = "" if bool(pd.isna(raw_id)) else str(raw_id).strip()
        geometry = cast("BaseGeometry | None", raw_geometry)
        if not identifier or identifier in keys:
            msg = f"{path}:{layer} has a blank or duplicate profile ID {identifier!r} in {id_field!r}"
            raise ValueError(msg)
        if geometry is None or not geometry.is_valid:
            msg = f"Profile {identifier!r} has null or invalid geometry"
            raise ValueError(msg)
        part = split_profile_line(geometry, line_name=identifier, disconnected_handling="error")[0]
        if not isfinite(part.length):
            msg = f"Profile {identifier!r} has nonfinite length"
            raise ValueError(msg)
        profiles.append((identifier, part))
        keys.add(identifier)
    return profiles


def _anchors(line: LineString, distances: Iterable[float]) -> Iterable[tuple[float, float]]:
    for distance in distances:
        point = line.interpolate(distance)
        yield point.x, point.y


def _csv_text(value: str) -> str:
    if value.lstrip().startswith(("=", "+", "-", "@")):
        return "'" + value
    return value


def _value(value: float) -> float | None:
    return float(value) if isfinite(value) else None


def _hydraulic_samples(
    line: LineString,
    case: ProfileCase,
    spacing_m: float,
    method: SamplingMethod,
    terrain: FloatArray,
) -> tuple[FloatArray, FloatArray, FloatArray, FloatArray]:
    _, water = sample_raster_along_line(line, case.water_level, spacing_m, method=method)
    if case.concurrent_speed is None:
        speed = np.full_like(water, np.nan)
    else:
        _, speed = sample_raster_along_line(line, case.concurrent_speed, spacing_m, method=method)
    if (speed < 0).any():
        msg = f"{case.concurrent_speed}: sampled negative speed for case {case.name!r}"
        raise ValueError(msg)
    with np.errstate(over="raise"):
        difference = water - terrain
    energy = np.full_like(water, np.nan)
    for index in np.flatnonzero((difference > 0) & np.isfinite(speed)):
        level = float(water[index]) + velocity_head(float(speed[index]))
        if not isfinite(level):
            msg = f"Nonfinite energy grade for case {case.name!r}"
            raise ValueError(msg)
        energy[index] = level
    return water, difference, speed, energy


def _plot_and_write(
    lines: list[tuple[str, LineString]],
    terrain_path: Path,
    cases: Sequence[ProfileCase],
    spacing_m: float,
    method: SamplingMethod,
    vertical_datum: str,
    include_sags: bool,
    directory: Path,
) -> list[dict[str, object]]:
    profiles: list[dict[str, object]] = []
    with ExitStack() as stack:
        stations_file = stack.enter_context((directory / "stations.csv").open("w", encoding="utf-8", newline=""))
        stations = csv.writer(stations_file)
        stations.writerow(
            (
                "profile_id",
                "station",
                "chainage_m",
                "easting_m",
                "northing_m",
                "terrain_m",
                "case",
                "water_level_m",
                "water_minus_terrain_m",
                "speed_m_s",
                "energy_grade_m",
            )
        )
        lows = None
        if include_sags:
            lows_file = stack.enter_context((directory / "road_low_points.csv").open("w", encoding="utf-8", newline=""))
            lows = csv.writer(lows_file)
            lows.writerow(
                (
                    "profile_id",
                    "start_chainage_m",
                    "end_chainage_m",
                    "mid_chainage_m",
                    "easting_m",
                    "northing_m",
                    "crest_m",
                    "left_rise_m",
                    "right_rise_m",
                )
            )

        for index, (identifier, line) in enumerate(lines, start=1):
            chainage, terrain = sample_raster_along_line(line, terrain_path, spacing_m, method=method)
            coordinates = tuple(_anchors(line, chainage))
            low_points = road_sags(terrain) if lows is not None else ()
            figure = Figure(figsize=(10, 5), layout="constrained")
            FigureCanvasAgg(figure)
            axes = figure.add_subplot()
            axes.plot(chainage, terrain, label="Terrain", color="saddlebrown")
            if lows is not None:
                for low in low_points:
                    start = float(chainage[low.first_station])
                    end = float(chainage[low.last_station])
                    mid = (start + end) / 2
                    point = line.interpolate(mid)
                    lows.writerow(
                        (
                            _csv_text(identifier),
                            start,
                            end,
                            mid,
                            point.x,
                            point.y,
                            low.elevation_m,
                            low.left_rise_m,
                            low.right_rise_m,
                        )
                    )
                    axes.plot(mid, low.elevation_m, color="black", marker="v")

            blank = np.full_like(terrain, np.nan)
            cases_with_values: list[tuple[str, FloatArray, FloatArray, FloatArray, FloatArray]] = []
            for case in cases:
                water, difference, speed, energy = _hydraulic_samples(line, case, spacing_m, method, terrain)
                water_line = axes.plot(chainage, water, label=f"{case.name} water level")[0]
                if np.isfinite(energy).any():
                    axes.plot(chainage, energy, "--", color=water_line.get_color(), label=f"{case.name} energy grade")
                cases_with_values.append((case.name, water, difference, speed, energy))
            if not cases_with_values:
                cases_with_values.append(("", blank, blank, blank, blank))

            for name, water, difference, speed, energy in cases_with_values:
                for station, ((x, y), distance, z, w, dz, v, e) in enumerate(
                    zip(coordinates, chainage, terrain, water, difference, speed, energy, strict=True), start=1
                ):
                    stations.writerow(
                        (
                            _csv_text(identifier),
                            station,
                            distance,
                            x,
                            y,
                            _value(z),
                            _csv_text(name),
                            _value(w),
                            _value(dz),
                            _value(v),
                            _value(e),
                        )
                    )

            axes.set(title=identifier, xlabel="Chainage (m)", ylabel=f"Elevation (m, {vertical_datum})")
            axes.grid(alpha=0.25)
            axes.legend()
            plot = f"profile_{index:03d}.png"
            figure.savefig(directory / plot, dpi=160)
            profiles.append(
                {
                    "profile_id": identifier,
                    "plot": plot,
                    "length_m": float(line.length),
                    "station_count": int(chainage.size),
                    "valid_terrain_stations": int(np.count_nonzero(np.isfinite(terrain))),
                    "road_low_point_count": len(low_points) if include_sags else None,
                }
            )
    return profiles


def publish_longitudinal_review(
    lines_path: Path,
    terrain_path: Path,
    destination: Path | None,
    *,
    vertical_datum: str,
    id_field: str = "Code",
    layer: str | None = None,
    cases: Sequence[ProfileCase] = (),
    spacing_m: float | None = None,
    method: SamplingMethod = "bilinear_masked",
    include_sags: bool = False,
) -> list[dict[str, object]]:
    """Write a new bundle of station CSV, profile PNGs, manifest and optional road sags.

    Chainage starts at the first vertex after reprojecting lines to the terrain
    CRS and merging connected line parts. Each case is sampled at the terrain
    stations. Provide contemporaneous speed solely when the supplied speed
    and levels describe the same hydraulic state. At positive water-minus-
    terrain difference, energy grade is elevation plus velocity head (alpha=1).
    Missing raster values remain blank, and depth differences retain their sign.
    Use a destination of None to validate sources and return profile IDs and
    lengths without sampling or creating files.
    """
    datum = vertical_datum.strip()
    if not datum or not id_field.strip():
        msg = "Supply a nonblank vertical datum and profile ID field"
        raise ValueError(msg)
    names = [case.name.strip() for case in cases]
    if not all(names) or len(set(names)) != len(names):
        msg = "Supply unique, nonblank hydraulic case names"
        raise ValueError(msg)
    terrain = _inspect_raster(terrain_path, vertical_datum=datum)
    spacing = terrain.cell_spacing_m / 2 if spacing_m is None else spacing_m
    if not isfinite(spacing) or spacing <= 0:
        msg = "Station spacing must be positive and finite"
        raise ValueError(msg)
    for case in cases:
        water = _inspect_raster(case.water_level, vertical_datum=datum)
        speed = (
            _inspect_raster(case.concurrent_speed, vertical_datum=datum, speed=True) if case.concurrent_speed else water
        )
        if terrain.crs != water.crs or terrain.crs != speed.crs:
            msg = f"Case {case.name!r} must use the terrain CRS {terrain.crs}"
            raise ValueError(msg)
    resolved_layer = resolve_profile_layer_name(lines_path, layer)
    lines = _read_lines(lines_path, resolved_layer, id_field, terrain.crs)
    if destination is None:
        return [{"profile_id": identifier, "length_m": float(line.length)} for identifier, line in lines]
    try:
        package_version = version("ryan-tools")
    except PackageNotFoundError:
        package_version = None
    manifest: dict[str, Any] = {
        "schema_version": 1,
        "ryan_tools_version": package_version,
        "lines": str(lines_path.absolute()),
        "layer": resolved_layer,
        "id_field": id_field,
        "terrain": str(terrain_path.absolute()),
        "horizontal_crs": terrain.crs.to_string(),
        "vertical_datum": datum,
        "maximum_spacing_m": spacing,
        "sampling_method": method,
        "cases": [
            {
                "name": case.name,
                "water_level": str(case.water_level.absolute()),
                "concurrent_speed": str(case.concurrent_speed.absolute()) if case.concurrent_speed else None,
            }
            for case in cases
        ],
        "energy_grade_gravity_m_s2": GRAVITATIONAL_ACCELERATION,
        "energy_grade_coefficient": 1.0,
    }
    with staged_new_output(destination) as stage:
        stage.mkdir()
        profiles = _plot_and_write(lines, terrain_path, cases, spacing, method, datum, include_sags, stage)
        manifest["profiles"] = profiles
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return profiles
