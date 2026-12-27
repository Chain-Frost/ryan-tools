"""Hydraulic observations for one event, with explicit time units and site criteria."""

import csv
from collections.abc import Mapping
from dataclasses import dataclass
from math import isfinite
from pathlib import Path

from .closure_intervals import IntervalMethod
from .roadway_closure import (
    ClosureAssessment,
    EventIdentity,
    HydraulicField,
    HydraulicSeries,
    InputUnit,
    TrafficabilityPolicy,
    assess_trafficability,
)
from .units import convert_value

_HYDRAULIC_UNITS: dict[HydraulicField, str] = {"discharge": "m³/s", "depth": "m", "velocity": "m/s"}


def _read_number(raw: str, no_data_values: tuple[float, ...]) -> float:
    if not raw.strip():
        msg = "Missing table observation"
        raise ValueError(msg)
    value = float(raw)
    if not isfinite(value) or value in no_data_values:
        msg = "Nonfinite or no-data table observation"
        raise ValueError(msg)
    return value


def _read_columns(
    path: Path, requested: list[str], no_data_values: tuple[float, ...], delimiter: str = ","
) -> dict[str, list[float]]:
    data: dict[str, list[float]] = {name: [] for name in requested}
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, delimiter=delimiter, strict=True)
        header = next(reader, None)
        if header is None or len(header) != len(set(header)) or not set(requested).issubset(header):
            msg = "Duplicate header or missing table columns"
            raise ValueError(msg)
        positions = {name: header.index(name) for name in requested}
        for row in reader:
            try:
                if len(row) != len(header):
                    msg = "Table row has missing or extra fields"
                    raise ValueError(msg)
                for name, index in positions.items():
                    data[name].append(_read_number(row[index], no_data_values))
            except ValueError as exc:
                msg = f"Invalid observation at {path}, line {reader.line_num}: {exc}"
                raise ValueError(msg) from exc
    return data


def read_hydraulic_csv(
    path: Path,
    identity: EventIdentity,
    *,
    time_column: str,
    time_to_hours: float | None = None,
    time_unit: str | None = None,
    columns: Mapping[HydraulicField, str],
    column_units: Mapping[str, str] | None = None,
    no_data_values: tuple[float, ...] = (),
) -> HydraulicSeries:
    """Read aligned SI hydraulic values without sorting or gap filling.

    Supply exactly one of time_unit (e.g. "min") and the legacy
    time_to_hours multiplier. column_units, if supplied, must declare every
    selected hydraulic column. Otherwise hydraulic columns are assumed SI,
    as before. No unit is inferred from the header or observed values.
    No-data markers apply in source units. The source path is the actual CSV.
    """
    requested = _validate_columns(time_column, columns)
    clock = _clock_unit(time_column, time_to_hours, time_unit)
    _validate_unit_columns(column_units, requested[1:])
    hydraulic = _hydraulic_units(columns, column_units)
    data = _read_columns(path, requested, no_data_values)
    _convert_columns(data, (clock, *hydraulic))
    evidence = (clock, *hydraulic) if time_unit is not None or column_units is not None else ()
    return _series(path, identity, data, tuple(data[time_column]), columns, evidence)


def _validate_columns(time_column: str, columns: Mapping[HydraulicField, str]) -> list[str]:
    if not columns:
        msg = "Hydraulic columns required"
        raise ValueError(msg)
    if not set(columns).issubset({"discharge", "depth", "velocity"}):
        msg = "Unsupported hydraulic field"
        raise ValueError(msg)
    requested = [time_column, *columns.values()]
    if len(set(requested)) != len(requested):
        msg = "Time and hydraulic columns must be distinct"
        raise ValueError(msg)
    return requested


def _clock_unit(column: str, factor: float | None, unit: str | None) -> InputUnit:
    if (factor is None) == (unit is None):
        msg = "Supply exactly one of time_unit and time_to_hours"
        raise ValueError(msg)
    if unit is not None:
        return InputUnit(column, unit, "h", convert_value(1, unit, "h"))
    if factor is None or isinstance(factor, bool) or not isfinite(factor) or factor <= 0:
        msg = "Positive time conversion and hydraulic columns required"
        raise ValueError(msg)
    return InputUnit(column, None, "h", factor)


def _validate_unit_columns(units: Mapping[str, str] | None, columns: list[str]) -> None:
    if units is not None and set(units) != set(columns):
        msg = "column_units must declare exactly the selected hydraulic columns"
        raise ValueError(msg)


def _hydraulic_units(columns: Mapping[HydraulicField, str], units: Mapping[str, str] | None) -> tuple[InputUnit, ...]:
    return tuple(
        InputUnit(column, units[column], _HYDRAULIC_UNITS[key], convert_value(1, units[column], _HYDRAULIC_UNITS[key]))
        if units is not None
        else InputUnit(column, None, _HYDRAULIC_UNITS[key], 1)
        for key, column in columns.items()
    )


def _convert_columns(data: dict[str, list[float]], declarations: tuple[InputUnit, ...]) -> None:
    for declaration in declarations:
        source, target = declaration.source_unit, declaration.effective_unit
        values = data[declaration.column]
        if source is not None:
            data[declaration.column] = [convert_value(value, source, target) for value in values]
        elif declaration.factor != 1:
            data[declaration.column] = [value * declaration.factor for value in values]


def _series(
    path: Path,
    identity: EventIdentity,
    data: dict[str, list[float]],
    times: tuple[float, ...],
    columns: Mapping[HydraulicField, str],
    evidence: tuple[InputUnit, ...],
) -> HydraulicSeries:
    source = EventIdentity(
        str(path.absolute()),
        identity.location,
        identity.scenario,
        identity.aep,
        identity.duration,
        identity.tp,
        str(path.absolute().parent),
    )
    return HydraulicSeries(
        source,
        times,
        tuple(data[columns["discharge"]]) if "discharge" in columns else None,
        tuple(data[columns["depth"]]) if "depth" in columns else None,
        tuple(data[columns["velocity"]]) if "velocity" in columns else None,
        input_units=evidence,
    )


@dataclass(frozen=True)
class ClosureSite:
    """One site in a wide table, with explicit SI field names and decision rule."""

    columns: Mapping[HydraulicField, str]
    policy: TrafficabilityPolicy


def assess_closure_table(
    path: Path,
    sites: Mapping[str, ClosureSite],
    *,
    time_column: str,
    time_to_hours: float | None = None,
    time_unit: str | None = None,
    column_units: Mapping[str, str] | None = None,
    max_gap_hours: float | None,
    delimiter: str,
    scenario: str = "",
    aep: str = "",
    duration: str = "",
    tp: str = "",
    method: IntervalMethod = "linear",
    no_data_values: tuple[float, ...] = (),
) -> dict[str, ClosureAssessment]:
    """Assess a single event across selected sites in a wide CSV or TSV.

    Read the common clock and selected observations once. Require distinct
    field columns per site to guard against attributing one result to multiple
    locations. Unselected columns are ignored. Return no partial assessment.
    Time and hydraulic declarations follow read_hydraulic_csv. max_gap_hours
    and all policy thresholds remain in the canonical calculation units.
    """
    if delimiter not in (",", "\t"):
        msg = "Specify a comma or tab delimiter"
        raise ValueError(msg)
    if not sites or not time_column.strip():
        msg = "A time column and at least one site are required"
        raise ValueError(msg)
    clock = _clock_unit(time_column, time_to_hours, time_unit)
    requested = [time_column]
    for location, site in sites.items():
        if not location.strip() or any(not name.strip() for name in site.columns.values()):
            msg = "Site and column names must be nonblank"
            raise ValueError(msg)
        requested.extend(_validate_columns(time_column, site.columns)[1:])
    if len(requested) != len(set(requested)):
        msg = "Hydraulic columns must be distinct across sites"
        raise ValueError(msg)
    _validate_unit_columns(column_units, requested[1:])
    site_units = {location: _hydraulic_units(site.columns, column_units) for location, site in sites.items()}
    data = _read_columns(path, requested, no_data_values, delimiter)
    _convert_columns(data, (clock, *(item for items in site_units.values() for item in items)))
    times = tuple(data[time_column])
    assessments: dict[str, ClosureAssessment] = {}
    for location, site in sites.items():
        identity = EventIdentity("", location, scenario, aep, duration, tp)
        try:
            evidence = (clock, *site_units[location]) if time_unit is not None or column_units is not None else ()
            series = _series(path, identity, data, times, site.columns, evidence)
            assessments[location] = assess_trafficability(
                series, site.policy, max_gap_hours=max_gap_hours, method=method
            )
        except ValueError as exc:
            msg = f"Invalid closure input for {location!r} in {path}: {exc}"
            raise ValueError(msg) from exc
    return assessments
