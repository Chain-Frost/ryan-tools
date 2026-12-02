"""CSV adapter for one location/event with explicit time units and columns."""

import csv
from collections.abc import Mapping
from math import isfinite
from pathlib import Path

from .roadway_closure import EventIdentity, HydraulicField, HydraulicSeries


def read_hydraulic_csv(
    path: Path,
    identity: EventIdentity,
    *,
    time_column: str,
    time_to_hours: float,
    columns: Mapping[HydraulicField, str],
    no_data_values: tuple[float, ...] = (),
) -> HydraulicSeries:
    """Read aligned SI hydraulic values without sorting or gap filling."""
    if not isfinite(time_to_hours) or time_to_hours <= 0 or not columns:
        msg = "Positive time conversion and hydraulic columns required"
        raise ValueError(msg)
    requested = [time_column, *columns.values()]
    if len(set(requested)) != len(requested):
        msg = "Time and hydraulic columns must be distinct"
        raise ValueError(msg)
    times: list[float] = []
    values: dict[HydraulicField, list[float]] = {field: [] for field in columns}

    def number(raw: str | None) -> float:
        if raw is None or not raw.strip():
            msg = "Missing CSV observation"
            raise ValueError(msg)
        value = float(raw)
        if not isfinite(value) or value in no_data_values:
            msg = "Nonfinite or no-data CSV observation"
            raise ValueError(msg)
        return value

    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        header = reader.fieldnames or []
        if len(header) != len(set(header)) or not set(requested).issubset(header):
            msg = "Duplicate header or missing CSV columns"
            raise ValueError(msg)
        for row in reader:
            try:
                if None in row:
                    msg = "CSV row has extra fields"
                    raise ValueError(msg)
                times.append(number(row[time_column]) * time_to_hours)
                for field, column in columns.items():
                    values[field].append(number(row[column]))
            except ValueError as exc:
                msg = f"Invalid observation at {path}, line {reader.line_num}: {exc}"
                raise ValueError(msg) from exc

    source = EventIdentity(
        str(path.absolute()), identity.location, identity.scenario, identity.aep, identity.duration, identity.tp
    )
    return HydraulicSeries(
        source,
        tuple(times),
        tuple(values["discharge"]) if "discharge" in values else None,
        tuple(values["depth"]) if "depth" in values else None,
        tuple(values["velocity"]) if "velocity" in values else None,
    )
