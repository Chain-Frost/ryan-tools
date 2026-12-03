"""Adapt processed PO frames without modifying legacy ingestion or grouping."""

from collections.abc import Iterator
from dataclasses import dataclass
from itertools import chain
from math import isfinite

import pandas as pd
from pandas import DataFrame

from ..hydrology.roadway_closure import EventIdentity, HydraulicField, HydraulicSeries
from .closure_durations_functions import first_value


@dataclass(frozen=True)
class POEvent:
    """Observed event with valid series or an explicit unusable reason."""

    identity: EventIdentity
    series: HydraulicSeries | None
    error: str | None


def iter_po_closure_events(po_df: DataFrame, *, measurement_type: str, field: HydraulicField) -> Iterator[POEvent]:
    """Map one PO measurement to a supplied SI hydraulic field, hours.

    This preserves the established group identity and actual file path where
    available, not an expected-run manifest. Ambiguous multi-file groups are
    refused even if their timestamps happen not to overlap.
    Multivariate aligned inputs use HydraulicSeries directly.
    """
    if field not in ("discharge", "depth", "velocity"):
        msg = "Unsupported hydraulic field"
        raise ValueError(msg)
    required = {"Type", "Location", "Time", "Value"}
    if not required.issubset(po_df.columns):
        msg = "PO frame missing Type, Location, Time or Value"
        raise ValueError(msg)
    filtered = po_df.loc[po_df["Type"].astype(str).str.strip().str.lower().eq(measurement_type.lower())]
    keys = [
        key
        for key in ("directory_path", "trim_runcode", "Location", "aep_text", "duration_text", "tp_text")
        if key in filtered.columns
    ]
    for _, group in filtered.groupby(keys, dropna=False, observed=False):
        directory = first_value(group["directory_path"]) if "directory_path" in keys else ""
        source = first_value(group["path"]) if "path" in group.columns else directory
        identity = EventIdentity(
            source,
            first_value(group["Location"]),
            first_value(group["trim_runcode"]) if "trim_runcode" in keys else "",
            first_value(group["aep_text"]) if "aep_text" in keys else "",
            first_value(group["duration_text"]) if "duration_text" in keys else "",
            first_value(group["tp_text"]) if "tp_text" in keys else "",
            directory,
        )
        try:
            if "path" in group.columns:
                paths = group["path"].astype("string").fillna("").str.strip()
                if not source or not paths.eq(source).all():
                    msg = "PO group contains missing or multiple source paths"
                    raise ValueError(msg)
            times = tuple(float(value) for value in pd.to_numeric(group["Time"], errors="coerce").astype(float))
            values = tuple(float(value) for value in pd.to_numeric(group["Value"], errors="coerce").astype(float))
            if not identity.location or any(not isfinite(value) or value == -99999.0 for value in chain(times, values)):
                msg = "Missing location or nonfinite/no-data PO observation"
                raise ValueError(msg)
            series = HydraulicSeries(
                identity,
                times,
                discharge=values if field == "discharge" else None,
                depth=values if field == "depth" else None,
                velocity=values if field == "velocity" else None,
            )
        except (TypeError, ValueError) as exc:
            yield POEvent(identity, None, str(exc))
        else:
            yield POEvent(identity, series, None)
