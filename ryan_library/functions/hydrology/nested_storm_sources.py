"""Build IFD curves from saved BoM and ARR inputs without selecting ensemble TPs."""

from __future__ import annotations

import hashlib
import json
import re
from bisect import bisect_left
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from importlib import import_module
from math import isfinite, log10
from pathlib import Path
from typing import Any, Literal, Protocol, cast

from .event_frequency import aep_from_one_in_x
from .nested_storms import ArrFileEvidence, BomDepthSource, DepthAnchor, EventLosses, RainfallCurve, curve_from_bom
from .rainfall_loss_screening import LossSpec


class ArrResponse(Protocol):
    """Public PyTUFLOW response interface, independent of TP selection."""

    def ifd_table(self, year: int) -> Mapping[str, Any]: ...

    def layer(self, name: str, required: bool = False) -> Mapping[str, Any] | None: ...

    def climate_change_rainfall_factors(
        self, baseline_year: int, ssp: str
    ) -> tuple[Sequence[float], Sequence[float]]: ...

    def climate_change_loss_factors(self, baseline_year: int, ssp: str) -> tuple[float, float]: ...


def read_arr_response(path: Path) -> ArrResponse:
    """Use PyTUFLOW's response object; never fall back to a network request."""
    return _parse_arr_file(path.read_bytes())[0]


def _parse_arr_file(data: bytes) -> tuple[ArrResponse, dict[str, Any]]:
    raw: object = json.loads(data.decode("utf-8"))
    if not isinstance(raw, dict):
        msg = "ARR response must be a JSON object"
        raise ValueError(msg)
    constructor = cast(
        "Callable[[dict[str, Any]], ArrResponse]", import_module("pytuflow.arr.api_client").ArrApiResponse
    )
    record = cast("dict[str, Any]", raw)
    return constructor(record), record


class ArrClient(Protocol):
    def fetch(self, config: object) -> ArrResponse: ...

    def build_params(self, config: object) -> dict[str, Any]: ...

    base_url: str


def validate_arr_climate(climate: tuple[int, str]) -> None:
    year, ssp = climate
    if type(year) is not int or year not in range(2030, 2101, 10) or ssp not in ("SSP1", "SSP2", "SSP3", "SSP5"):
        msg = "ARR climate requires a decade from 2030 to 2100 and an exact SSP1, SSP2, SSP3 or SSP5"
        raise ValueError(msg)


def arr_point_request(
    latitude: float,
    longitude: float,
    *,
    aep: str,
    duration_min: int,
    climate: tuple[int, str] | None = None,
    max_retries: int | None = None,
) -> tuple[ArrClient, object]:
    """Build the existing PyTUFLOW point request without executing it."""
    if not isfinite(latitude) or not -90 <= latitude <= 90 or not isfinite(longitude) or not -180 <= longitude <= 180:
        msg = "Invalid ARR latitude/longitude"
        raise ValueError(msg)
    if type(duration_min) is not int or duration_min <= 0:
        msg = "ARR request requires positive integer duration in minutes"
        raise ValueError(msg)
    config_factory = cast(
        "Callable[[dict[str, Any]], object]", import_module("pytuflow.arr.config").ArrConfig.from_dict
    )
    settings: dict[str, Any] = {
        "site": {"name": "nested_storm", "latitude": latitude, "longitude": longitude},
        "events": {"aep": [aep], "duration": [duration_min]},
        "output": {"path": "."},
    }
    if climate is not None:
        validate_arr_climate(climate)
        year, ssp = climate
        settings["climate_change"] = {"enabled": True, "scenarios": [{"baseline_year": year, "ssp": ssp}]}
    if max_retries is not None:
        settings["max_retries"] = max_retries
    client = cast("ArrClient", import_module("pytuflow.arr.api_client").ArrApiClient())
    return client, config_factory(settings)


def fetch_arr_response(
    latitude: float, longitude: float, *, aep: str, duration_min: int, climate: tuple[int, str] | None = None
) -> ArrResponse:
    """Explicit live point request through PyTUFLOW; no temporal pattern downloads."""
    client, config = arr_point_request(latitude, longitude, aep=aep, duration_min=duration_min, climate=climate)
    return client.fetch(config)


def read_bom_source(path: Path) -> BomDepthSource:
    """Use the established BoM CSV reader, not another CSV dialect parser."""
    reader = cast("Callable[[Path], BomDepthSource]", import_module("pyrorb.bom_ifd").read_bom_ifd_csv)
    return reader(path)


def _arr_probability_label(aep: str) -> str:
    """Adapt unambiguous BoM notation to the existing PyTUFLOW interface."""
    label = re.sub(r"\s+AEP$", "", aep.strip(), flags=re.IGNORECASE).strip()
    match = re.fullmatch(r"1\s*(?:in|/|:)\s*(\d+(?:\.\d+)?)", label, flags=re.IGNORECASE)
    if match is not None:
        return f"1 in {match.group(1)}"
    if label.upper().endswith("EY"):
        return f"{label[:-2].strip()}EY"
    if label.endswith("%"):
        return f"{label[:-1].strip()}%"
    return label


def arr_aep_percentage(aep: str) -> float:
    """Admit explicit percentages and exact one-in-N probability semantics only."""
    label = _arr_probability_label(aep)
    if label.endswith("%"):
        probability = float(label[:-1])
    elif label.startswith("1 in "):
        return aep_from_one_in_x(float(label[5:]))
    else:
        msg = "ARR table requires an explicit AEP percentage or one-in-N probability"
        raise ValueError(msg)
    if not isfinite(probability) or not 0 < probability <= 100:
        msg = "Invalid AEP percentage"
        raise ValueError(msg)
    return probability


def _exact_column(table: Mapping[str, Any], aep: str) -> dict[int, float]:
    """Select an exact numerical AEP column; never round or clamp probabilities."""
    probability = arr_aep_percentage(aep)
    columns = cast("Sequence[object]", table["columns"])
    indices = cast("Sequence[object]", table["index"])
    rows = cast("Sequence[Sequence[object]]", table["data"])
    selected = [index for index, value in enumerate(columns) if float(str(value)) == probability]
    if len(selected) != 1 or len(indices) != len(rows):
        msg = f"Missing or ambiguous ARR AEP/duration table for {aep}"
        raise ValueError(msg)
    result: dict[int, float] = {}
    for raw_duration, row in zip(indices, rows, strict=True):
        duration = float(str(raw_duration))
        if not isfinite(duration) or duration <= 0 or not duration.is_integer() or int(duration) in result:
            msg = "ARR durations must be unique positive integer minutes"
            raise ValueError(msg)
        if len(row) != len(columns):
            msg = "ARR table row and column counts disagree"
            raise ValueError(msg)
        value = float(str(row[selected[0]]))
        if not isfinite(value) or value < 0:
            msg = "Invalid ARR table value"
            raise ValueError(msg)
        result[int(duration)] = value
    if not result:
        msg = "Empty ARR table"
        raise ValueError(msg)
    return result


def _interpolate_factor(value: float, axes: tuple[float, ...], factors: tuple[float, ...]) -> float:
    index = bisect_left(axes, value)
    if index == 0:
        return factors[0]
    if index == len(axes):
        return factors[-1]
    fraction = (value - axes[index - 1]) / (axes[index] - axes[index - 1])
    return factors[index - 1] + fraction * (factors[index] - factors[index - 1])


def _rainfall_factors(response: ArrResponse, durations: Sequence[int], climate: tuple[int, str]) -> dict[int, float]:
    """Match ArrEngine's log-duration interpolation of public source factors."""
    validate_arr_climate(climate)
    hours, factors = response.climate_change_rainfall_factors(*climate)
    pairs = sorted(zip(hours, factors, strict=True))
    if not pairs or any(
        not isfinite(hour) or hour <= 0 or not isfinite(factor) or factor <= 0 for hour, factor in pairs
    ):
        msg = "Invalid climate rainfall factors"
        raise ValueError(msg)
    axes = tuple(log10(hour) for hour, _ in pairs)
    values = tuple(factor for _, factor in pairs)
    if len(set(axes)) != len(axes):
        msg = "Duplicate climate factor duration"
        raise ValueError(msg)
    return {duration: _interpolate_factor(log10(duration / 60), axes, values) for duration in durations}


def arf_for_curve(
    response: ArrResponse | None,
    *,
    aep: str,
    durations: Sequence[int],
    area_km2: float,
    override: float | None = None,
) -> dict[int, float]:
    """Use PyTUFLOW ARF calculations, or explicitly override all factors."""
    if not isfinite(area_km2) or area_km2 < 0:
        msg = "Catchment area must be finite and nonnegative"
        raise ValueError(msg)
    if override is not None:
        if not isfinite(override) or not 0 <= override <= 1:
            msg = "ARF override must be within [0, 1]"
            raise ValueError(msg)
        return dict.fromkeys(durations, override)
    if area_km2 <= 1:
        return dict.fromkeys(durations, 1.0)
    if response is None:
        msg = "Calculated ARF for area >1 km² requires an ARR response"
        raise ValueError(msg)
    calculate = cast("Callable[..., Any]", import_module("pytuflow.arr.arf").arf_factors)
    params = response.layer("ARFParams", required=True)
    if params is None:
        msg = "ARR response lacks ARFParams"
        raise ValueError(msg)
    label = _arr_probability_label(aep)
    table = calculate(area_km2, durations, [label], dict(params), arf_frequent=False, min_arf=0)
    return {duration: float(str(table.loc[duration, label])) for duration in durations}


def _arf_notes(area_km2: float, factors: Mapping[int, float], override: float | None) -> tuple[str, ...]:
    notes: list[str] = []
    if override is not None:
        notes.append(f"Explicit ARF override: {override:g}")
    elif area_km2 > 1:
        notes.append("Calculated ARFs: verify AEP applicability (0.05%-50%) and unity fallbacks")
        if any(duration < 30 for duration in factors):
            notes.append("ARF anchors below 30 min are extrapolated")
        if area_km2 > 30000 or any(duration > 10080 for duration in factors):
            notes.append("ARF area/duration exceeds published generalised limits")
        if area_km2 > 1000 and any(duration <= 720 for duration in factors):
            notes.append("ARF short-duration area exceeds 1000 km²")
    if any(value == 0 for value in factors.values()):
        notes.append("Zero ARF: review physical plausibility")
    return tuple(notes)


def curve_from_arr_response(
    response: ArrResponse,
    aep: str,
    *,
    source: str,
    baseline_year: int = 2030,
    climate: tuple[int, str] | None = None,
    area_km2: float = 0,
    arf_override: float | None = None,
) -> RainfallCurve:
    """Use exact IFD rows without requiring TPs. CC factors multiply the 1990 IFD.

    Only exact source AEP/duration anchors are admitted. No TP downloads or
    event assembly are performed; loss selection is separate.
    """
    source_year = 1990 if climate is not None else baseline_year
    depths = _exact_column(response.ifd_table(source_year), aep)
    durations = tuple(sorted(depths))
    rain_factors = dict.fromkeys(durations, 1.0) if climate is None else _rainfall_factors(response, durations, climate)
    arfs = arf_for_curve(response, aep=aep, durations=durations, area_km2=area_km2, override=arf_override)
    anchors = tuple(
        DepthAnchor(duration, depths[duration], arfs[duration], rain_factors[duration]) for duration in durations
    )
    scenario = None if climate is None else f"{climate[0]}_{climate[1]}"
    return RainfallCurve(
        aep,
        source,
        anchors,
        scenario,
        _arf_notes(area_km2, arfs, arf_override),
        ifd_baseline_year=source_year,
        area_km2=area_km2,
        source_arf_override=arf_override,
    )


def curve_from_arr_file(
    path: Path,
    aep: str,
    *,
    baseline_year: int = 2030,
    climate: tuple[int, str] | None = None,
    area_km2: float = 0,
    arf_override: float | None = None,
) -> RainfallCurve:
    """Build an offline curve with evidence from the same bytes passed to PyTUFLOW.

    Use exact native AEP labels and the same settings as curve_from_arr_response.
    The provider's input echo is preserved as text when available. Layer names
    indicate availability only. Missing metadata stays absent. No live fallback.
    """
    data = path.read_bytes()
    response, record = _parse_arr_file(data)
    inputs = record.get("input_data")
    layers = record.get("layers")
    coordinates = cast("dict[str, Any]", inputs) if isinstance(inputs, dict) else {}
    names = tuple(sorted(cast("dict[str, Any]", layers))) if isinstance(layers, dict) else ()
    evidence = ArrFileEvidence(
        hashlib.sha256(data).hexdigest(),
        str(record["datahub_version"]) if record.get("datahub_version") is not None else None,
        str(coordinates["Latitude"]) if coordinates.get("Latitude") is not None else None,
        str(coordinates["Longitude"]) if coordinates.get("Longitude") is not None else None,
        names,
    )
    curve = curve_from_arr_response(
        response,
        aep,
        source=str(path),
        baseline_year=baseline_year,
        climate=climate,
        area_km2=area_km2,
        arf_override=arf_override,
    )
    return replace(curve, evidence=evidence)


def curve_from_bom_file(
    path: Path,
    aep: str,
    *,
    response: ArrResponse | None = None,
    area_km2: float = 0,
    arf_override: float | None = None,
    rainfall_factors: Mapping[int, float] | None = None,
    scenario: str | None = None,
) -> RainfallCurve:
    """Reuse the established BoM reader and the existing ARR ARF calculation."""
    ifd = read_bom_source(path)
    factors = arf_for_curve(response, aep=aep, durations=ifd.durations_min, area_km2=area_km2, override=arf_override)
    curve = curve_from_bom(
        ifd, aep, source=str(path), arf_by_duration=factors, rainfall_factors=rainfall_factors, scenario=scenario
    )
    return replace(
        curve,
        cautions=_arf_notes(area_km2, factors, arf_override),
        area_km2=area_km2,
        source_arf_override=arf_override,
    )


def regional_storm_losses(
    response: ArrResponse,
    aep: str,
    *,
    continuing_loss_timing: Literal["fractional", "full_increment"] = "fractional",
) -> tuple[LossSpec, str]:
    """Opt-in generic full-storm IL/CL from a single Data Hub layer.

    Read the exact NSW AEP row when NewStormLosses exists; otherwise use the
    non-NSW summary, or the legacy summary if no current layer exists. Refuse
    missing/ambiguous current values rather than silently fall back or
    extrapolate NSW losses. This is not the probability-neutral burst table.
    """
    current = response.layer("NewStormLosses")
    if current is not None:
        probability = arr_aep_percentage(aep)
        rows = cast("Sequence[Mapping[str, object]]", current["losses"])
        matches = [row for row in rows if float(str(row["AEP"]).strip().removesuffix("%")) == probability]
        if len(matches) != 1:
            msg = f"No unique NewStormLosses row for {aep}; supply explicit user losses"
            raise ValueError(msg)
        row = matches[0]
        return (
            LossSpec(
                float(str(row["Storm Initial Loss (mm)"])),
                continuing_loss_mm_per_hour=float(str(row["Continuing Loss (mm/h)"])),
                continuing_loss_timing=continuing_loss_timing,
            ),
            f"ARR NewStormLosses ({aep})",
        )
    for layer in ("StormLossesNonNSW", "StormLosses"):
        summary = response.layer(layer)
        if summary is not None:
            return (
                LossSpec(
                    float(str(summary["Storm Initial Losses (mm)"])),
                    continuing_loss_mm_per_hour=float(str(summary["Storm Continuing Losses (mm/h)"])),
                    continuing_loss_timing=continuing_loss_timing,
                ),
                f"ARR {layer}",
            )
    msg = "No regional storm loss data; supply explicit user losses"
    raise ValueError(msg)


def selected_preburst_ratio(
    response: ArrResponse, aep: str, duration_min: int, *, percentile: str
) -> tuple[float, str]:
    """Read an exact PB ratio to point depth; no extrapolation/interpolation.

    Recommended uses RecPreburst if present, otherwise Preburst50.
    """
    if percentile not in {"recommended", "10%", "25%", "50%", "75%", "90%"}:
        msg = "Unsupported ARR preburst percentile"
        raise ValueError(msg)
    layer = "RecPreburst" if percentile == "recommended" else f"Preburst{percentile[:-1]}"
    table = response.layer(layer)
    if table is None and percentile == "recommended":
        layer = "Preburst50"
        table = response.layer(layer, required=True)
    if table is None:
        msg = f"ARR response lacks {layer}"
        raise ValueError(msg)
    return _exact_column(table, aep)[duration_min], layer


def arr_preburst_ratio(response: ArrResponse, aep: str, duration_min: int, *, percentile: str) -> float:
    """Return only the exact source preburst ratio; use selected_preburst_ratio for provenance."""
    return selected_preburst_ratio(response, aep, duration_min, percentile=percentile)[0]


def constant_preburst_increments(
    curve: RainfallCurve, duration_min: int, *, timestep_min: int, preburst_duration_min: int, ratio: float
) -> tuple[float, ...]:
    """Construct an explicitly chosen constant-rate complete-storm prefix.

    Uses scenario point depth, not areal depth, and never selects a duration
    or shape automatically. The prefix is gross rain before loss accounting.
    """
    if (
        type(timestep_min) is not int
        or type(preburst_duration_min) is not int
        or timestep_min <= 0
        or preburst_duration_min <= 0
        or preburst_duration_min % timestep_min
    ):
        msg = "Preburst duration must be a positive integer multiple of the timestep"
        raise ValueError(msg)
    if not isfinite(ratio) or ratio < 0:
        msg = "Preburst ratio must be finite and nonnegative"
        raise ValueError(msg)
    anchors = {anchor.duration_min: anchor for anchor in curve.anchors}
    if duration_min not in anchors:
        msg = "Preburst requires an exact target-duration IFD anchor"
        raise ValueError(msg)
    count = preburst_duration_min // timestep_min
    depth = anchors[duration_min].scenario_point_mm * ratio
    if not isfinite(depth):
        msg = "Nonfinite preburst depth"
        raise ValueError(msg)
    return (depth / count,) * count


def apply_arr_loss_factors(response: ArrResponse, losses: EventLosses, climate: tuple[int, str]) -> EventLosses:
    """Apply source factors to baseline user-supplied IL/CL before PB reduction."""
    validate_arr_climate(climate)
    if (
        losses.climate_factors_source is not None
        or losses.initial_loss_factor != 1
        or losses.continuing_loss_factor != 1
    ):
        msg = "Do not combine ARR climate loss factors with additional loss factors"
        raise ValueError(msg)
    il_factor, cl_factor = response.climate_change_loss_factors(*climate)
    return replace(
        losses,
        initial_loss_factor=il_factor,
        continuing_loss_factor=cl_factor,
        climate_factors_source=f"ARR ClimateChange {climate[0]}_{climate[1]}",
    )


def _select_loss_spec(data: dict[str, Any], response: ArrResponse | None, aep: str, *, regional: bool) -> None:
    if regional:
        if response is None or "spec" in data:
            msg = "Regional losses require ARR data and no user spec"
            raise ValueError(msg)
        timing = data.pop("continuing_loss_timing", "fractional")
        spec, source = regional_storm_losses(response, aep, continuing_loss_timing=timing)
        data["spec"], data["source"] = spec, source
        data.setdefault("mode", "storm_reduce")
        if data["mode"] == "burst":
            msg = "Regional losses are full-storm losses; choose storm_reduce or complete"
            raise ValueError(msg)
        if data["mode"] == "storm_reduce" and not any(
            key in data for key in ("arr_preburst_percentile", "preburst_ratio", "preburst_depth_mm")
        ):
            data["arr_preburst_percentile"] = "recommended"
    else:
        if "spec" not in data:
            msg = "Supply user loss spec or explicitly opt in to arr_regional_losses"
            raise ValueError(msg)
        data["spec"] = LossSpec(**data["spec"])


def _select_preburst(
    data: dict[str, Any], response: ArrResponse | None, curve: RainfallCurve, duration: int, timestep: int
) -> None:
    if "preburst_increments_mm" in data:
        data["preburst_increments_mm"] = tuple(data["preburst_increments_mm"])
    percentile = data.pop("arr_preburst_percentile", None)
    prefix_duration = data.pop("preburst_duration_min", None)
    if percentile is None:
        if prefix_duration is not None:
            msg = "Constant preburst duration requires an ARR preburst percentile"
            raise ValueError(msg)
        return
    if response is None or any(
        key in data for key in ("preburst_ratio", "preburst_depth_mm", "preburst_increments_mm")
    ):
        msg = "ARR percentile requires a response and no additional PB depth, ratio or increments"
        raise ValueError(msg)
    ratio, layer = selected_preburst_ratio(response, curve.aep, duration, percentile=percentile)
    data["preburst_source"] = f"ARR {layer}"
    if data.get("mode") == "complete":
        if prefix_duration is None:
            msg = "Complete storm with ARR percentile requires explicit preburst_duration_min"
            raise ValueError(msg)
        data["preburst_increments_mm"] = constant_preburst_increments(
            curve, duration, timestep_min=timestep, preburst_duration_min=prefix_duration, ratio=ratio
        )
    elif prefix_duration is not None:
        msg = "Preburst duration is only applicable to complete storms"
        raise ValueError(msg)
    else:
        data["preburst_ratio"] = ratio


def arr_event_losses(
    data: dict[str, Any],
    response: ArrResponse | None,
    climate: tuple[int, str] | None,
    curve: RainfallCurve,
    duration: int,
    timestep: int,
) -> EventLosses:
    """Resolve the same explicit loss configuration for single and batch workflows."""
    data = dict(data)
    regional = data.pop("arr_regional_losses", False)
    if not isinstance(regional, bool):
        msg = "arr_regional_losses must be a boolean"
        raise ValueError(msg)
    _select_loss_spec(data, response, curve.aep, regional=regional)
    _select_preburst(data, response, curve, duration, timestep)
    adjust = data.pop("arr_climate_loss_factors", regional and climate is not None)
    if not isinstance(adjust, bool):
        msg = "arr_climate_loss_factors must be a boolean"
        raise ValueError(msg)
    losses = EventLosses(**data)
    if adjust:
        if response is None or climate is None:
            msg = "ARR climate loss factors require ARR response and selected scenario"
            raise ValueError(msg)
        losses = apply_arr_loss_factors(response, losses, climate)
    return losses
