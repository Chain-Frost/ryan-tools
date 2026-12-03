"""CSV adapter for one location/event with explicit time units and columns."""

import csv
from collections.abc import Mapping
from math import isfinite
from pathlib import Path

from .roadway_closure import EventIdentity, HydraulicField, HydraulicSeries


def _read_number(raw: str, no_data_values: tuple[float, ...]) -> float:
    if not raw.strip():
        msg = "Missing CSV observation"
        raise ValueError(msg)
    value = float(raw)
    if not isfinite(value) or value in no_data_values:
        msg = "Nonfinite or no-data CSV observation"
        raise ValueError(msg)
    return value


def _read_columns(path: Path, requested: list[str], no_data_values: tuple[float, ...]) -> dict[str, list[float]]:
    data: dict[str, list[float]] = {name: [] for name in requested}
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        header = next(reader, None)
        if header is None or len(header) != len(set(header)) or not set(requested).issubset(header):
            msg = "Duplicate header or missing CSV columns"
            raise ValueError(msg)
        positions = {name: header.index(name) for name in requested}
        for row in reader:
            try:
                if len(row) != len(header):
                    msg = "CSV row has missing or extra fields"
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
    data = _read_columns(path, requested, no_data_values)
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
        tuple(value * time_to_hours for value in data[time_column]),
        tuple(data[columns["discharge"]]) if "discharge" in columns else None,
        tuple(data[columns["depth"]]) if "depth" in columns else None,
        tuple(data[columns["velocity"]]) if "velocity" in columns else None,
    )
