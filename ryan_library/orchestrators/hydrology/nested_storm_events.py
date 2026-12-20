"""Read, validate and export nested storms from a JSON list of events."""

from __future__ import annotations

import json
from math import fsum
from pathlib import Path
from typing import Any, Literal, cast

from ...functions.hydrology.nested_storm_sources import (
    ArrResponse,
    curve_from_arr_response,
    curve_from_bom_file,
    fetch_arr_response,
    read_arr_response,
)
from ...functions.hydrology.nested_storm_sources import (
    arr_event_losses as _loss_options,
)
from ...functions.hydrology.nested_storm_tuflow import write_tuflow_bundle
from ...functions.hydrology.nested_storms import (
    DepthAnchor,
    RainfallCurve,
    StormResult,
    generate_storm,
    write_tuflow_csv,
)

ResponseCache = dict[Path | tuple[float, float, bool], ArrResponse]


def _response(
    settings: dict[str, Any],
    directory: Path,
    cache: ResponseCache,
    climate: tuple[int, str] | None,
    duration: int,
    *,
    allow_network: bool,
) -> tuple[ArrResponse | None, str | None]:
    has_point = "latitude" in settings or "longitude" in settings
    if "arr_response" in settings:
        if has_point:
            msg = "Specify saved ARR response or live coordinates, not both"
            raise ValueError(msg)
        path = (directory / Path(settings["arr_response"])).absolute()
        if path not in cache:
            cache[path] = read_arr_response(path)
        return cache[path], str(path)
    if not has_point:
        return None, None
    if not allow_network:
        msg = "Live ARR coordinates require explicit --allow-network"
        raise ValueError(msg)
    latitude, longitude = float(settings["latitude"]), float(settings["longitude"])
    key = (latitude, longitude, climate is not None)
    if key not in cache:
        cache[key] = fetch_arr_response(
            latitude, longitude, aep=settings["aep"], duration_min=duration, climate=climate
        )
    return cache[key], f"ARR point {latitude},{longitude}"


def _source_curve(
    raw: dict[str, Any], directory: Path, cache: ResponseCache, *, allow_network: bool
) -> tuple[RainfallCurve, ArrResponse | None, tuple[int, str] | None]:
    if "curve" in raw:
        if "source" in raw:
            msg = "Specify curve or source, not both"
            raise ValueError(msg)
        data: dict[str, Any] = dict(raw["curve"])
        data["anchors"] = tuple(DepthAnchor(**anchor) for anchor in data["anchors"])
        return RainfallCurve(**data), None, None
    settings = cast("dict[str, Any]", raw["source"])
    climate = None
    if "climate" in settings:
        year, ssp = settings["climate"]
        climate = (year, ssp)
    response, response_source = _response(
        settings, directory, cache, climate, raw["duration_min"], allow_network=allow_network
    )
    area = float(settings.get("area_km2", 0))
    override = settings.get("arf_override")
    if settings["kind"] == "arr":
        if response is None or response_source is None:
            msg = "ARR source requires saved arr_response or explicitly enabled live coordinates"
            raise ValueError(msg)
        curve = curve_from_arr_response(
            response,
            settings["aep"],
            source=response_source,
            baseline_year=int(settings.get("baseline_year", 2030)),
            climate=climate,
            area_km2=area,
            arf_override=override,
        )
    elif settings["kind"] == "bom":
        if climate is not None:
            msg = "BoM source requires explicit rainfall factors, not ARR baseline/SSP selection"
            raise ValueError(msg)
        factors = settings.get("rainfall_factors")
        curve = curve_from_bom_file(
            (directory / Path(settings["path"])).absolute(),
            settings["aep"],
            response=response,
            area_km2=area,
            arf_override=override,
            rainfall_factors={int(k): float(v) for k, v in factors.items()} if factors is not None else None,
            scenario=settings.get("scenario"),
        )
    else:
        msg = "Source kind must be arr or bom"
        raise ValueError(msg)
    return curve, response, climate


def _event(raw: dict[str, Any], directory: Path, cache: ResponseCache, *, allow_network: bool) -> StormResult:
    curve, response, climate = _source_curve(raw, directory, cache, allow_network=allow_network)
    options: dict[str, Any] = dict(raw.get("options", {}))
    duration = raw["duration_min"]
    if "losses" in options:
        options["losses"] = _loss_options(
            options["losses"], response, climate, curve, duration, options.get("timestep_min", 1)
        )
    return generate_storm(curve, duration, **options)


def read_events(path: Path, *, allow_network: bool = False) -> dict[str, StormResult]:
    rows: object = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(rows, list) or not rows:
        msg = "Config must be a nonempty JSON event list"
        raise ValueError(msg)
    storms: dict[str, StormResult] = {}
    cache: ResponseCache = {}
    for raw in cast("list[dict[str, Any]]", rows):
        name = str(raw["name"])
        if name in storms:
            msg = f"Duplicate event name: {name}"
            raise ValueError(msg)
        storms[name] = _event(raw, path.parent, cache, allow_network=allow_network)
    return storms


def _report(storms: dict[str, StormResult], kind: str) -> str:
    lines: list[str] = []
    for name, storm in storms.items():
        if kind == "excess" and storm.excess_mm is None:
            msg = f"No loss selection for {name}"
            raise ValueError(msg)
        lines.append(
            f"{name}: source={storm.curve.source}, AEP={storm.curve.aep}, scenario={storm.curve.scenario}, "
            f"burst={storm.burst_total_mm:g} mm, total={fsum(storm.gross_mm):g} mm, "
            f"PB={storm.preburst_mm:g} mm, IL/CL={storm.applied_losses}, ARF override={storm.arf_override}"
        )
        if storm.loss_selection is not None:
            selection = storm.loss_selection
            lines.append(
                f"  Loss source: {selection.source}; PB source: {selection.preburst_source}; "
                f"CC loss factors: {selection.climate_factors_source}"
            )
        for caution in storm.curve.cautions:
            lines.append(f"  Caution: {caution}")
        for check in storm.depth_checks:
            lines.append(f"  {check.duration_min} min: target={check.target_mm:g}, max={check.maximum_rolling_mm:g} mm")
    return "\n".join(lines)


def generate_events(
    path: Path,
    *,
    output: Path | None,
    kind: Literal["gross", "excess"],
    boundary_name: str | None,
    write: bool,
    allow_network: bool,
) -> str:
    """Generate the selected events and optionally publish a CSV or TUFLOW bundle."""
    if write and output is None:
        msg = "Supply --output with --config and --write"
        raise ValueError(msg)
    storms = read_events(path.absolute(), allow_network=allow_network)
    report = _report(storms, kind)
    if not write or output is None:
        return report + "\nPreview only; no files created."
    if boundary_name is not None:
        write_tuflow_bundle(output, storms, boundary_name=boundary_name, kind=kind)
    else:
        write_tuflow_csv(output, storms, kind=kind)
    return report
