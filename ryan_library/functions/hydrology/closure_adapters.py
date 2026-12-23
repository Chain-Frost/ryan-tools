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
    TrafficabilityPolicy,
    assess_trafficability,
)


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
    time_to_hours: float,
    columns: Mapping[HydraulicField, str],
    no_data_values: tuple[float, ...] = (),
) -> HydraulicSeries:
    """Read aligned SI hydraulic values without sorting or gap filling.

    Source path and directory are taken from the actual file, not caller labels.
    """
    requested = _validate_columns(time_column, time_to_hours, columns)
    data = _read_columns(path, requested, no_data_values)
    times = tuple(value * time_to_hours for value in data[time_column])
    return _series(path, identity, data, times, columns)


def _validate_columns(time_column: str, time_to_hours: float, columns: Mapping[HydraulicField, str]) -> list[str]:
    if not isfinite(time_to_hours) or time_to_hours <= 0 or not columns:
        msg = "Positive time conversion and hydraulic columns required"
        raise ValueError(msg)
    if not set(columns).issubset({"discharge", "depth", "velocity"}):
        msg = "Unsupported hydraulic field"
        raise ValueError(msg)
    requested = [time_column, *columns.values()]
    if len(set(requested)) != len(requested):
        msg = "Time and hydraulic columns must be distinct"
        raise ValueError(msg)
    return requested


def _series(
    path: Path,
    identity: EventIdentity,
    data: dict[str, list[float]],
    times: tuple[float, ...],
    columns: Mapping[HydraulicField, str],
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
    time_to_hours: float,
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
    """
    if delimiter not in (",", "\t"):
        msg = "Specify a comma or tab delimiter"
        raise ValueError(msg)
    if not sites or not time_column.strip():
        msg = "A time column and at least one site are required"
        raise ValueError(msg)
    requested = [time_column]
    for location, site in sites.items():
        if not location.strip() or any(not name.strip() for name in site.columns.values()):
            msg = "Site and column names must be nonblank"
            raise ValueError(msg)
        requested.extend(_validate_columns(time_column, time_to_hours, site.columns)[1:])
    if len(requested) != len(set(requested)):
        msg = "Hydraulic columns must be distinct across sites"
        raise ValueError(msg)
    data = _read_columns(path, requested, no_data_values, delimiter)
    times = tuple(value * time_to_hours for value in data[time_column])
    assessments: dict[str, ClosureAssessment] = {}
    for location, site in sites.items():
        identity = EventIdentity("", location, scenario, aep, duration, tp)
        try:
            series = _series(path, identity, data, times, site.columns)
            assessments[location] = assess_trafficability(
                series, site.policy, max_gap_hours=max_gap_hours, method=method
            )
        except ValueError as exc:
            msg = f"Invalid closure input for {location!r} in {path}: {exc}"
            raise ValueError(msg) from exc
    return assessments
