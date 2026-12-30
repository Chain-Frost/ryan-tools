"""Offline-first orchestration for nominated catchment nested-frequency storms."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field, fields, replace
from importlib import import_module
from itertools import product
from math import fsum, isfinite
from pathlib import Path
from typing import Any, Literal

import pandas as pd
from shapely.geometry import Point
from shapely.geometry.base import BaseGeometry

from ...functions.excel_export import ExcelExporter
from ...functions.file_publication import staged_new_output
from ...functions.file_verification import hash_file
from ...functions.hydrology import datapack_ifd
from ...functions.hydrology.nested_storm_cache import ArrPointCache, CachedResponse, PointRequest, point_request
from ...functions.hydrology.nested_storm_catchments import (
    Catchment,
    CatchmentInput,
    discover_catchments,
    read_catchments,
    write_inventory_gpkg,
)
from ...functions.hydrology.nested_storm_sources import (
    arr_aep_percentage,
    arr_event_losses,
    curve_from_arr_response,
    validate_arr_climate,
)
from ...functions.hydrology.nested_storm_tuflow import (
    RainKind,
    check_storm_files,
    column_bundle_files,
    validate_column_bundle,
    write_column_bundle,
)
from ...functions.hydrology.nested_storms import (
    EventLosses,
    GridEvidence,
    Loading,
    RainfallCurve,
    StormResult,
    generate_storm,
)
from ...functions.hydrology.rainfall_inputs.qualification import Location
from ...functions.hydrology.rainfall_loss_screening import LossSpec
from ...functions.versioning import get_tools_version

Climate = tuple[int, str] | None
Row = dict[str, Any]
LossSettings = dict[str, Any]


@dataclass(frozen=True, slots=True)
class Event:
    aep: str
    duration: int
    loading: Loading
    climate: Climate

    @property
    def scenario(self) -> str:
        return "BASE" if self.climate is None else f"{self.climate[0]}_{self.climate[1]}"

    @property
    def name(self) -> str:
        # Exact configured AEP as a safe token, without rounding/coalescing values.
        if not self.aep.endswith("%"):
            return f"WA_{self.aep}_D{self.duration:04d}_{self.loading}_{self.scenario}"
        return f"AEP_{self.aep.rstrip('%').replace('.', 'p')}_D{self.duration:04d}_{self.loading}_{self.scenario}"


@dataclass(frozen=True, slots=True)
class BatchConfig:
    catchment_inputs: tuple[CatchmentInput, ...]
    request_crs: str
    aeps: tuple[str, ...]
    durations: tuple[int, ...]
    timestep: int
    loadings: tuple[Loading, ...]
    include_baseline: bool
    climate_scenarios: tuple[tuple[int, str], ...]
    baseline_year: int
    apply_arf: bool
    losses: LossSettings
    output: Path
    cache: Path
    snapshot: str
    catchment_overrides: dict[str, Row] = field(default_factory=dict[str, Row])
    event_loss_overrides: tuple[Row, ...] = ()
    kinds: tuple[RainKind, ...] = ("gross",)
    mode: Literal["independent", "combined"] = "independent"
    workbook: bool = True
    plots: bool = False
    allow_network: bool = False
    max_requests: int = 0
    wa_root: Path | None = None
    wa_sampling: Literal["centroid", "polygon"] = "centroid"
    wa_tokens: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class BatchPlan:
    config: BatchConfig
    catchments: tuple[Catchment, ...]
    events: tuple[Event, ...]
    areas: dict[str, float]
    loss_settings: dict[tuple[str, str], LossSettings]


def add_catchment_options(parser: argparse.ArgumentParser, settings: Mapping[str, Any]) -> None:
    """Register catchment options using wrapper defaults. The caller owns parsing and process control."""
    parser.add_argument("--catchment-files", nargs="+", default=settings["CATCHMENT_FILES"])
    parser.add_argument(
        "--catchment-json",
        type=json.loads,
        default=settings["CATCHMENT_JSON"],
        help="Override catchment files with paths or structured input objects",
    )
    parser.add_argument("--search-directories", nargs="+", default=settings["SEARCH_DIRECTORIES"])
    parser.add_argument("--file-patterns", nargs="+", default=settings["FILE_PATTERNS"])
    parser.add_argument("--recursive", action=argparse.BooleanOptionalAction, default=settings["RECURSIVE"])
    parser.add_argument("--arr-request-crs", default=settings["ARR_REQUEST_CRS"], choices=["EPSG:4326", "EPSG:4283"])
    parser.add_argument("--aeps", nargs="+")
    parser.add_argument("--wa-root", type=Path, default=settings["WA_ROOT"])
    parser.add_argument("--wa-tokens", nargs="+", default=settings["WA_TOKENS"])
    parser.add_argument("--wa-sampling", choices=["centroid", "polygon"], default=settings["WA_SAMPLING"])
    parser.add_argument("--durations-min", nargs="+", type=int, default=settings["DURATIONS_MIN"])
    parser.add_argument("--timestep-min", type=int, default=settings["TIMESTEP_MIN"])
    parser.add_argument("--loading-patterns", nargs="+", default=settings["LOADING_PATTERNS"])
    parser.add_argument("--ifd-baseline-year", type=int)
    parser.add_argument(
        "--include-baseline", action=argparse.BooleanOptionalAction, default=settings["INCLUDE_BASELINE"]
    )
    parser.add_argument("--climate-scenarios", nargs="*", default=settings["CLIMATE_SCENARIOS"])
    parser.add_argument(
        "--apply-arf",
        action=argparse.BooleanOptionalAction,
        default=settings["APPLY_ARF"],
        help="Apply duration-specific ARR areal reduction factors (shipped default: ARF = 1.0)",
    )
    parser.add_argument("--losses", type=json.loads, default=settings["LOSSES"])
    parser.add_argument("--catchment-overrides", type=json.loads, default=settings["CATCHMENT_OVERRIDES"])
    parser.add_argument("--event-loss-overrides", type=json.loads, default=settings["EVENT_LOSS_OVERRIDES"])
    parser.add_argument("--arr-cache", type=Path, default=settings["ARR_CACHE"])
    parser.add_argument("--cache-snapshot", default=settings["CACHE_SNAPSHOT"])
    parser.add_argument("--export-gross", action=argparse.BooleanOptionalAction, default=settings["EXPORT_GROSS"])
    parser.add_argument("--export-excess", action=argparse.BooleanOptionalAction, default=settings["EXPORT_EXCESS"])
    parser.add_argument("--export-mode", choices=["independent", "combined"], default=settings["EXPORT_MODE"])
    parser.add_argument(
        "--write-qa-workbook", action=argparse.BooleanOptionalAction, default=settings["WRITE_QA_WORKBOOK"]
    )
    parser.add_argument("--write-plots", action=argparse.BooleanOptionalAction, default=settings["WRITE_PLOTS"])
    parser.add_argument("--max-requests", type=int, default=settings["MAX_REQUESTS"])


def _input(value: str | dict[str, Any]) -> CatchmentInput:
    if isinstance(value, str):
        return CatchmentInput(Path(value))
    settings = dict(value)
    settings["path"] = Path(settings["path"])
    return CatchmentInput(**settings)


def _climate(value: str) -> tuple[int, str]:
    year, ssp = value.split(":")
    return int(year), ssp


def batch_config(args: argparse.Namespace, *, default_aeps: Sequence[str], default_year: int) -> BatchConfig:
    """Resolve editable catchment settings and source-specific defaults."""
    wa = args.wa_root is not None
    if wa and args.aeps is not None:
        msg = "Select --wa-tokens instead of --aeps for the WA grid"
        raise ValueError(msg)
    if args.arr_request_crs is None and not wa:
        msg = "Select --arr-request-crs explicitly (EPSG:4326 or EPSG:4283)"
        raise ValueError(msg)
    inputs = discover_catchments(
        tuple(
            _input(row) for row in (args.catchment_json if args.catchment_json is not None else args.catchment_files)
        ),
        tuple(Path(directory) for directory in args.search_directories),
        args.file_patterns,
        recursive=args.recursive,
    )
    kinds: list[RainKind] = []
    if args.export_gross:
        kinds.append("gross")
    if args.export_excess:
        kinds.append("excess")
    return BatchConfig(
        catchment_inputs=inputs,
        request_crs=args.arr_request_crs or "EPSG:4283",
        wa_root=args.wa_root.absolute() if wa else None,
        wa_tokens=tuple(args.wa_tokens),
        wa_sampling=args.wa_sampling,
        aeps=() if wa else tuple(args.aeps or default_aeps),
        durations=tuple(args.durations_min),
        timestep=args.timestep_min,
        loadings=tuple(args.loading_patterns),
        include_baseline=args.include_baseline,
        climate_scenarios=tuple(_climate(v) for v in args.climate_scenarios),
        baseline_year=args.ifd_baseline_year if args.ifd_baseline_year is not None else (1990 if wa else default_year),
        apply_arf=args.apply_arf,
        losses=args.losses,
        output=(args.output or Path("nested_storms")).absolute(),
        cache=args.arr_cache.absolute(),
        snapshot=args.cache_snapshot,
        catchment_overrides=args.catchment_overrides,
        event_loss_overrides=tuple(args.event_loss_overrides),
        kinds=tuple(kinds),
        mode=args.export_mode,
        workbook=args.write_qa_workbook,
        plots=args.write_plots,
        allow_network=args.allow_network,
        max_requests=args.max_requests,
    )


def batch_summary(plan: BatchPlan) -> str:
    """Describe the planned rainfall matrix without acquiring any data."""
    config = plan.config
    lines: list[str] = []
    for c in plan.catchments:
        lines.append(
            f"{c.identity}: {c.area_km2:.6g} km²; ARF {plan.areas[c.identity]:.6g} km²; "
            f"{c.longitude:.8f}, {c.latitude:.8f}; {'; '.join(c.warnings)}"
        )
    lines.append(
        f"{len(plan.catchments)} catchments x {len(plan.events)} events = "
        f"{len(plan.catchments) * len(plan.events)} rainfall series"
    )
    if config.wa_root is not None:
        lines.append(
            f"Offline GDA94 WA {config.wa_sampling}, 1990, ARF 1.0. Tokens: {config.wa_tokens}. Grid verified on write."
        )
    else:
        max_points = len(plan.catchments) * (int(config.include_baseline) + int(bool(config.climate_scenarios)))
        lines.append(
            f"At most {max_points} distinct point/layer requests before cache reuse; live budget {config.max_requests}."
        )
    return "\n".join(lines)


def _validate_loss_config(  # noqa: C901
    data: LossSettings, event: Event, timestep: int, kinds: Sequence[RainKind]
) -> None:
    """Check local configuration before any acquisition; source values remain unknown."""
    options = dict(data)
    regional = options.pop("arr_regional_losses", False)
    adjust = options.pop("arr_climate_loss_factors", regional and event.climate is not None)
    if type(regional) is not bool or type(adjust) is not bool:
        msg = "Regional/ARR climate loss switches must be boolean"
        raise ValueError(msg)
    if regional:
        if "spec" in options:
            msg = "Regional losses cannot be combined with a user spec"
            raise ValueError(msg)
        spec = LossSpec(
            0, continuing_loss_mm_per_hour=0, continuing_loss_timing=options.pop("continuing_loss_timing", "fractional")
        )
        options.setdefault("mode", "storm_reduce")
        if options["mode"] == "burst":
            msg = "Regional losses require storm_reduce or complete"
            raise ValueError(msg)
        if options["mode"] == "storm_reduce" and not any(
            k in options for k in ("arr_preburst_percentile", "preburst_depth_mm", "preburst_ratio")
        ):
            options["arr_preburst_percentile"] = "recommended"
    else:
        if "spec" not in options:
            msg = "Supply explicit project losses (zero permitted) or opt in to ARR regional losses"
            raise ValueError(msg)
        spec = LossSpec(**options.pop("spec"))
    percentile = options.pop("arr_preburst_percentile", None)
    prefix = options.pop("preburst_duration_min", None)
    if percentile is not None:
        if percentile not in ("recommended", "10%", "25%", "50%", "75%", "90%"):
            msg = "Unsupported ARR preburst percentile"
            raise ValueError(msg)
        if any(k in options for k in ("preburst_depth_mm", "preburst_ratio", "preburst_increments_mm")):
            msg = "ARR percentile cannot be combined with explicit preburst"
            raise ValueError(msg)
        if options.get("mode") == "complete":
            if type(prefix) is not int or prefix <= 0 or prefix % timestep:
                msg = "Complete ARR preburst duration must be a positive multiple of timestep"
                raise ValueError(msg)
            options["preburst_increments_mm"] = (0.0,)
        else:
            if prefix is not None:
                msg = "Preburst duration requires complete mode"
                raise ValueError(msg)
            options["preburst_ratio"] = 0.0
    elif prefix is not None:
        msg = "Preburst duration requires ARR percentile"
        raise ValueError(msg)
    if "preburst_increments_mm" in options:
        options["preburst_increments_mm"] = tuple(options["preburst_increments_mm"])
    selected = EventLosses(spec, **options)
    if adjust and event.climate is None:
        msg = "ARR climate loss factors require a climate event (use scenario-specific overrides)"
        raise ValueError(msg)
    if adjust and (
        selected.initial_loss_factor != 1 or selected.continuing_loss_factor != 1 or selected.climate_factors_source
    ):
        msg = "Do not double-apply climate loss factors"
        raise ValueError(msg)
    if "gross" in kinds and (selected.proportional_loss_fraction != 0 or spec.runoff_coefficient is not None):
        msg = "Gross native IL/CL controls cannot encode proportional/coefficient losses; select excess only"
        raise ValueError(msg)


def _probabilities(config: BatchConfig) -> tuple[str, ...]:
    if config.wa_root is not None:
        tokens = config.wa_tokens
        if (
            config.aeps
            or not tokens
            or len(set(tokens)) != len(tokens)
            or any(not token.isascii() or not token.isalnum() for token in tokens)
        ):
            msg = "Use only unique native WA tokens, preserving leading zeroes"
            raise ValueError(msg)
        if config.wa_sampling not in ("centroid", "polygon") or config.request_crs != "EPSG:4283":
            msg = "WA sampling requires EPSG:4283 and centroid or polygon selection"
            raise ValueError(msg)
        if config.apply_arf or config.climate_scenarios or config.baseline_year != 1990 or config.allow_network:
            msg = "WA Datapack requires offline baseline 1990, unity ARF and no climate scenarios"
            raise ValueError(msg)
        return tokens
    if config.wa_tokens or config.wa_sampling != "centroid":
        msg = "WA options require a Datapack root"
        raise ValueError(msg)
    if any(not aep.endswith("%") or not aep[:-1].replace(".", "", 1).isdigit() for aep in config.aeps):
        msg = "Use explicit exact AEP percentage labels, e.g. 0.2%"
        raise ValueError(msg)
    percentages = [arr_aep_percentage(aep) for aep in config.aeps]
    if len(set(percentages)) != len(percentages):
        msg = "Duplicate AEP probability"
        raise ValueError(msg)
    return config.aeps


def prepare_batch(config: BatchConfig) -> BatchPlan:  # noqa: C901
    """Validate all local settings and GIS before any network or production write."""
    labels = _probabilities(config)
    if not labels or not config.durations or not config.loadings or not config.kinds:
        msg = "Select nonempty probabilities, durations, patterns and output kinds"
        raise ValueError(msg)
    if (
        type(config.timestep) is not int
        or config.timestep <= 0
        or any(type(d) is not int or d <= 0 or d % config.timestep for d in config.durations)
    ):
        msg = "Durations must be positive integer multiples of timestep"
        raise ValueError(msg)
    if len(set(config.durations)) != len(config.durations) or len(set(config.loadings)) != len(config.loadings):
        msg = "Duplicate duration/loading"
        raise ValueError(msg)
    if any(pattern not in ("FL", "ML", "BL") for pattern in config.loadings):
        msg = "Loading must be FL, ML or BL"
        raise ValueError(msg)
    if config.mode not in ("independent", "combined") or any(k not in ("gross", "excess") for k in config.kinds):
        msg = "Unknown export mode or rainfall kind"
        raise ValueError(msg)
    if len(set(config.kinds)) != len(config.kinds) or config.baseline_year not in (1990, 2030):
        msg = "Duplicate export kind or invalid IFD baseline year"
        raise ValueError(msg)
    if config.wa_root is None and (
        not config.snapshot.strip() or type(config.max_requests) is not int or config.max_requests < 0
    ):
        msg = "Specify an ARR cache snapshot and nonnegative request budget"
        raise ValueError(msg)
    if config.output.exists() or config.output.is_symlink():
        msg = f"Output already exists: {config.output}; choose a new directory"
        raise FileExistsError(msg)
    if config.wa_root is None and config.cache.exists() and not config.cache.is_dir():
        msg = f"ARR cache is not a directory: {config.cache}"
        raise ValueError(msg)
    # Compare physical containment through links and .. before allowing persistent cache writes.
    if config.wa_root is None and config.cache.resolve().is_relative_to(config.output.resolve()):
        msg = "Use a persistent cache outside the new output folder"
        raise ValueError(msg)
    scenarios: list[Climate] = [None] if config.include_baseline else []
    for scenario in config.climate_scenarios:
        validate_arr_climate(scenario)
        scenarios.append(scenario)
    if not scenarios or len(set(scenarios)) != len(scenarios):
        msg = "Select unique baseline/climate scenarios"
        raise ValueError(msg)
    events = tuple(
        Event(a, d, pattern, s) for a, d, pattern, s in product(labels, config.durations, config.loadings, scenarios)
    )
    if any(len(e.name) > 100 for e in events) or len({e.name.casefold() for e in events}) != len(events):
        msg = "Event tokens collide after encoding"
        raise ValueError(msg)
    catchments = read_catchments(config.catchment_inputs, request_crs=config.request_crs)
    identities = {c.identity for c in catchments}
    if set(config.catchment_overrides) - identities:
        msg = "Unknown catchment override ID"
        raise ValueError(msg)
    areas: dict[str, float] = {}
    losses: dict[tuple[str, str], LossSettings] = {}
    matched: set[int] = set()
    for c in catchments:
        override = config.catchment_overrides.get(c.identity, {})
        if set(override) - {"area_km2", "losses"}:
            msg = f"{c.identity}: unsupported catchment override"
            raise ValueError(msg)
        area = override.get("area_km2", c.area_km2)
        if not isinstance(area, (int, float)) or isinstance(area, bool) or not isfinite(area) or area <= 0:
            msg = f"{c.identity}: ARF area must be positive and finite"
            raise ValueError(msg)
        areas[c.identity] = float(area)
        for event in events:
            selected = {**config.losses, **override.get("losses", {})}
            for index, rule in enumerate(config.event_loss_overrides):
                if set(rule) - {"catchment", "aep", "duration", "scenario", "losses"} or "losses" not in rule:
                    msg = "Invalid event loss override fields"
                    raise ValueError(msg)
                if all(
                    rule.get(key, value) == value
                    for key, value in (
                        ("catchment", c.identity),
                        ("aep", event.aep),
                        ("duration", event.duration),
                        ("scenario", event.scenario),
                    )
                ):
                    matched.add(index)
                    selected.update(rule["losses"])
            try:
                if config.wa_root is not None and (
                    selected.get("arr_regional_losses") or selected.get("arr_preburst_percentile") is not None
                ):
                    msg = "WA Datapack requires explicit project losses and no ARR preburst lookup"
                    raise ValueError(msg)
                _validate_loss_config(selected, event, config.timestep, config.kinds)
            except (TypeError, ValueError) as exc:
                msg = f"{c.identity}/{event.name}: {exc}"
                raise ValueError(msg) from exc
            losses[c.identity, event.name] = selected
    if len(matched) != len(config.event_loss_overrides):
        msg = "At least one event loss override matches no requested event"
        raise ValueError(msg)
    return BatchPlan(config, catchments, events, areas, losses)


def _wa_curves(plan: BatchPlan) -> dict[tuple[str, str], RainfallCurve]:
    config = plan.config
    root = config.wa_root
    if root is None:
        return {}
    path = datapack_ifd.resolve_wa_ifd(root, root / "datapack-v1.2.json")
    sites: dict[str, BaseGeometry] = {
        c.identity: c.geometry if config.wa_sampling == "polygon" else Point(c.longitude, c.latitude)
        for c in plan.catchments
    }
    native = datapack_ifd.read_wa_curves(
        path, sites, config.wa_tokens, tuple(sorted(config.durations)), include_evidence=True, include_shorter=True
    )
    # Regional review uses the centroid even when depth is averaged over a polygon.
    locations = {c.identity: _centroid_location(c) for c in plan.catchments}
    return {
        key: replace(
            curve,
            ifd_baseline_year=1990,
            source_arf_override=1.0,
            **({"location": locations[key[0]]} if "location" in RainfallCurve.__dataclass_fields__ else {}),
        )
        for key, curve in native.items()
    }


def _requests(plan: BatchPlan) -> dict[tuple[str, bool], PointRequest]:
    config = plan.config
    # build_params only varies by coordinates/layer set, never AEP, duration or specific SSP/year.
    result: dict[tuple[str, bool], PointRequest] = {}
    for c in plan.catchments:
        for event in plan.events:
            key = c.identity, event.climate is not None
            if key not in result:
                result[key] = point_request(c, event.aep, event.duration, event.climate, config.snapshot)
    return result


def _centroid_location(catchment: Catchment) -> Location:
    crs = catchment.request_crs
    if crs not in ("EPSG:4283", "EPSG:4326"):
        msg = f"Unsupported sampling CRS: {crs}"
        raise ValueError(msg)
    return Location(
        catchment.latitude,
        catchment.longitude,
        crs,
        "centroid",
        hashlib.sha256(catchment.geometry.wkb).hexdigest(),
    )


def _arr_curve_evidence(curve: RainfallCurve, location: Location, cached: CachedResponse) -> RainfallCurve:
    metadata = {
        "location": location,
        # The cache hashes canonical JSON from PyTUFLOW's parsed response.
        "source_sha256": cached.sha256,
        "source_version": cached.source_version if isinstance(cached.source_version, str) else None,
        "retrieved_utc": cached.retrieved_utc,
    }
    # Released Hydrology versions can still generate storms without these optional fields.
    return replace(curve, **{item.name: metadata[item.name] for item in fields(curve) if item.name in metadata})


def _rows(
    catchment: Catchment, event: Event, storm: StormResult, cached: CachedResponse | None
) -> tuple[Row, list[Row]]:
    anchor = next(a for a in storm.curve.anchors if a.duration_min == event.duration)
    applied, selection = storm.applied_losses, storm.loss_selection
    if applied is None or selection is None or storm.excess_mm is None:
        msg = "Missing explicit loss accounting"
        raise ValueError(msg)
    gross = fsum(storm.gross_mm)
    excess = fsum(storm.excess_mm)
    proportional = gross * selection.proportional_loss_fraction
    initial_used = min(gross - proportional, applied.initial_loss_mm)
    continuing_used = (
        gross - proportional - initial_used - excess if applied.continuing_loss_mm_per_hour is not None else None
    )
    key = {
        "Catchment": catchment.identity,
        "Event": event.name,
        "AEP": event.aep if cached is not None else None,
        "WA token": event.aep if cached is None else None,
        "Duration min": event.duration,
        "Loading": event.loading,
        "Scenario": event.scenario,
    }
    evidence = storm.curve.evidence
    polygon = isinstance(evidence, GridEvidence) and evidence.geometry_type != "Point"
    row = {
        **key,
        "Response SHA256": cached.sha256 if cached else None,
        "WA grid SHA256": evidence.sha256 if isinstance(evidence, GridEvidence) else None,
        "WA sampling": evidence.weighting if isinstance(evidence, GridEvidence) else None,
        "IFD year": storm.curve.ifd_baseline_year,
        "Point IFD mm": None if polygon else anchor.point_depth_mm,
        "Polygon mean IFD mm": anchor.point_depth_mm if polygon else None,
        "Climate rainfall factor": anchor.rainfall_factor,
        "ARF": anchor.arf,
        "Areal burst mm": storm.burst_total_mm,
        "Preburst mm": storm.preburst_mm,
        "Gross mm": gross,
        "IL mm": applied.initial_loss_mm,
        "CL mm/h": applied.continuing_loss_mm_per_hour,
        "IL factor": selection.initial_loss_factor,
        "CL factor": selection.continuing_loss_factor,
        "Loss mode": selection.mode,
        "Loss source": selection.source,
        "Preburst source": selection.preburst_source,
        "Climate loss source": selection.climate_factors_source,
        "Proportional loss": selection.proportional_loss_fraction,
        "Effective mm": excess,
        "Total removed mm": gross - excess,
        "Proportional loss removed mm": proportional,
        "Initial loss removed mm": initial_used,
        "Continuing loss removed mm": continuing_used,
        "Peak gross mm/h": max(storm.gross_mm) * 60 / storm.timestep_min,
        "Peak bin end min": (storm.gross_mm.index(max(storm.gross_mm)) + 1) * storm.timestep_min,
        "Status": "generated",
        "Warnings": "; ".join((*catchment.warnings, *storm.curve.cautions)),
    }
    checks: list[Row] = []
    for check in storm.depth_checks:
        discrepancy = check.maximum_rolling_mm - check.target_mm
        checks.append(
            {
                **key,
                "Nested duration min": check.duration_min,
                "Target mm": check.target_mm,
                "Rolling maximum mm": check.maximum_rolling_mm,
                "Difference mm": discrepancy,
                "Absolute difference mm": abs(discrepancy),
                "Difference %": 100 * discrepancy / check.target_mm if check.target_mm else None,
                "Disposition": "review" if abs(discrepancy) > 1e-9 else "match",
            }
        )
    return row, checks


def _write_rows(path: Path, rows: Sequence[Row], empty_fields: Sequence[str]) -> None:
    fields = list(dict.fromkeys(key for row in rows for key in row)) or list(empty_fields)
    with path.open("x", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def _plot(path: Path, storm: StormResult) -> None:
    # Optional plotting via the public object-oriented API; no GUI or pyplot state.
    figure = import_module("matplotlib.figure").Figure()
    axes = figure.subplots()
    times = [i * storm.timestep_min / 60 for i in range(len(storm.gross_mm))]
    axes.bar(times, storm.gross_mm, width=storm.timestep_min / 60, align="edge")
    axes.set(xlabel="Hours", ylabel="Gross mm per interval")
    with path.open("xb") as stream:
        figure.savefig(stream, format="png")


def run_batch(plan: BatchPlan) -> bool:
    """Publish a complete run or diagnostic-only failure. I/O errors leave no new destination."""
    plan.config.output.parent.mkdir(parents=True, exist_ok=True)
    with staged_new_output(plan.config.output) as output:
        return _write_batch(plan, output)


def _write_batch(plan: BatchPlan, output: Path) -> bool:  # noqa: C901
    config = plan.config
    native = _wa_curves(plan)
    requests = _requests(plan) if config.wa_root is None else {}
    cache = ArrPointCache(config.cache)
    responses: dict[str, CachedResponse] = {}
    missing: dict[str, PointRequest] = {}
    for request in requests.values():
        if request.key in responses or request.key in missing:
            continue
        cached = cache.read(request)
        if cached is None:
            missing[request.key] = request
        else:
            responses[request.key] = cached
    if missing and (not config.allow_network or len(missing) > config.max_requests):
        msg = f"{len(missing)} ARR cache misses; explicit network opt-in and sufficient request budget required"
        raise ValueError(msg)
    output.mkdir()
    qa = output / "qa"
    qa.mkdir()
    event_rows: list[Row] = []
    check_rows: list[Row] = []
    failures: list[Row] = []
    storms: dict[str, dict[str, StormResult]] = {}
    source_error: str | None = None
    for request in missing.values():
        try:
            responses[request.key] = cache.acquire(request, allow_network=config.allow_network)
        except Exception as exc:  # noqa: BLE001 - PyTUFLOW source errors stop further requests (including 403/429).
            source_error = str(exc)
            break
    for c in plan.catchments:
        site: dict[str, StormResult] = {}
        storms[c.identity] = site
        curves: dict[tuple[str, Climate], RainfallCurve] = {}
        location = _centroid_location(c) if config.wa_root is None else None
        for event in plan.events:
            key = {
                "Catchment": c.identity,
                "Event": event.name,
                "AEP": event.aep if config.wa_root is None else None,
                "WA token": event.aep if config.wa_root is not None else None,
                "Duration min": event.duration,
                "Loading": event.loading,
                "Scenario": event.scenario,
            }
            try:
                cached = None
                if location is None:
                    curve = native[c.identity, event.aep]
                else:
                    request = requests[c.identity, event.climate is not None]
                    if request.key not in responses:
                        msg = f"ARR acquisition stopped: {source_error}"
                        raise ValueError(msg)
                    cached = responses[request.key]
                    curve_key = event.aep, event.climate
                    if curve_key not in curves:
                        curve = curve_from_arr_response(
                            cached.response,
                            event.aep,
                            source=f"ARR point {c.latitude},{c.longitude} ({c.request_crs})",
                            baseline_year=config.baseline_year,
                            climate=event.climate,
                            area_km2=plan.areas[c.identity],
                            arf_override=None if config.apply_arf else 1.0,
                        )
                        curves[curve_key] = _arr_curve_evidence(curve, location, cached)
                    curve = curves[curve_key]
                if curve.anchors[0].duration_min > config.timestep:
                    msg = f"Minimum supported timestep is {curve.anchors[0].duration_min} min"
                    raise ValueError(msg)
                loss = arr_event_losses(
                    plan.loss_settings[c.identity, event.name],
                    cached.response if cached is not None else None,
                    event.climate,
                    curve,
                    event.duration,
                    config.timestep,
                )
                storm = generate_storm(
                    curve, event.duration, timestep_min=config.timestep, loading=event.loading, losses=loss
                )
                row, checks = _rows(c, event, storm, cached)
                site[event.name] = storm
                event_rows.append(row)
                check_rows.extend(checks)
            except Exception as exc:  # noqa: BLE001 - Every unsupported event must have an explicit QA disposition.
                failures.append({**key, "Reason": str(exc)})
                event_rows.append({**key, "Status": "failed", "Warnings": str(exc)})
    bundles = [storms] if config.mode == "combined" else [{name: values} for name, values in storms.items()]
    if not failures:
        try:
            for kind in config.kinds:
                for bundle in bundles:
                    validate_column_bundle(bundle, kind=kind)
        except ValueError as exc:
            failures.append({"Catchment": "BATCH", "Event": "EXPORT", "Reason": str(exc)})
    expected = {
        "catchment_inventory.gpkg",
        "catchment_inventory.csv",
        "qa/event_summary.csv",
        "qa/rolling_depth_checks.csv",
        "qa/failed_events.csv",
    }
    if not failures:
        for kind in config.kinds:
            parent = output / f"rainfall_{kind}"
            if config.mode != "combined":
                parent.mkdir()
            for bundle in bundles:
                folder = parent if config.mode == "combined" else parent / next(iter(bundle))
                expected.update(
                    (folder / member).relative_to(output).as_posix() for member in column_bundle_files(bundle)
                )
                write_column_bundle(folder, bundle, kind=kind)
        if config.plots:
            plots = output / "plots"
            plots.mkdir()
            for name, values in storms.items():
                for event_name, storm in values.items():
                    plot = plots / f"{name}_{event_name}.png"
                    expected.add(plot.relative_to(output).as_posix())
                    _plot(plot, storm)
    for row in event_rows:
        row["Export status"] = "not exported (batch incomplete)" if failures else "exported"
    inventory: list[Row] = []
    for c in plan.catchments:
        inventory.append(
            {
                "Catchment": c.identity,
                "Source file": str(c.path),
                "Layer": c.layer,
                "Source CRS": c.source_crs,
                "Equal area CRS": c.projection,
                "ARR request CRS": c.request_crs if not native else None,
                "WA grid CRS": c.request_crs if native else None,
                "Longitude": c.longitude,
                "Latitude": c.latitude,
                "Area km2": c.area_km2,
                "ARF area km2": plan.areas[c.identity],
                "Warnings": "; ".join(c.warnings),
                "Responses": "; ".join(
                    responses[r.key].sha256
                    for (identity, _), r in requests.items()
                    if identity == c.identity and r.key in responses
                ),
            }
        )
    write_inventory_gpkg(output / "catchment_inventory.gpkg", plan.catchments, plan.areas)
    _write_rows(output / "catchment_inventory.csv", inventory, ("Catchment",))
    _write_rows(qa / "event_summary.csv", event_rows, ("Catchment", "Event", "Status"))
    _write_rows(qa / "rolling_depth_checks.csv", check_rows, ("Catchment", "Event", "Nested duration min"))
    _write_rows(qa / "failed_events.csv", failures, ("Catchment", "Event", "Reason"))
    if config.workbook:
        expected.add("qa/nested_storm_summary.xlsx")
    files = sorted(expected | {"qa/manifest.json"})
    provenance: Row = {
        "status": "failed" if failures else "complete",
        "native_qualified": False,
        "requested_events": len(plan.events) * len(plan.catchments),
        "generated_events": sum(map(len, storms.values())),
        "export_mode": config.mode,
        "arf_override": None if config.apply_arf else 1.0,
        "configuration": asdict(config),
        "rainfall_source": "WA Datapack" if native else "ARR point",
        "wa_curves": [
            {"catchment": site, "token": token, "curve": asdict(curve)} for (site, token), curve in native.items()
        ],
        "ryan_tools": get_tools_version(),
        "pytuflow": get_tools_version("pytuflow"),
        "loss_convention": "Python binned excess; native IL exhaustion may occur within an interval",
        "responses": [
            {
                "request": request.metadata,
                "cache_file": str(value.path),
                "sha256": value.sha256,
                "retrieved_utc": value.retrieved_utc,
                "source_version": value.source_version,
            }
            for request in requests.values()
            if (value := responses.get(request.key)) is not None
        ],
        "files": files,
    }
    if config.workbook:
        provenance_rows: list[Row] = [
            {"Setting": key, "Value": json.dumps(value, default=str)}
            for key, value in provenance.items()
            if key not in ("configuration", "responses", "files", "wa_curves")
        ]
        provenance_rows.extend(
            {"Setting": f"configuration.{key}", "Value": json.dumps(value, default=str)}
            for key, value in asdict(config).items()
        )
        provenance_rows.extend(
            {"Setting": "response", "Value": json.dumps(value, default=str)} for value in provenance["responses"]
        )
        provenance_rows.extend({"Setting": "WA curve", "Value": json.dumps(value)} for value in provenance["wa_curves"])
        provenance_rows.extend({"Setting": "file", "Value": value} for value in provenance["files"])
        tables = [inventory, event_rows, check_rows, provenance_rows, failures]
        frames = [pd.DataFrame(table) for table in tables]
        if not failures:
            frames[-1] = pd.DataFrame({"Catchment": [], "Event": [], "Reason": []})
        ExcelExporter().export_dataframes(
            {
                "nested_storm_summary": {
                    "dataframes": frames,
                    "sheets": ["Catchment inventory", "Event summary", "Rolling checks", "Provenance", "Failed events"],
                }
            },
            output_directory=qa,
            file_name="nested_storm_summary.xlsx",
        )
    check_storm_files(output, expected)
    provenance["sha256"] = {name: hash_file(output / name).hex() for name in sorted(expected)}
    with (qa / "manifest.json").open("x", encoding="utf-8") as stream:
        json.dump(provenance, stream, indent=2, default=str, allow_nan=False)
    return not failures
