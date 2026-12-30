"""Adapt processed PO frames without modifying legacy ingestion or grouping."""

from collections.abc import Iterator
from dataclasses import dataclass
from itertools import chain
from math import isfinite

import pandas as pd
from pandas import DataFrame

from ...processors.tuflow.base_processor import BaseProcessor
from ..hydrology.roadway_closure import EventIdentity, HydraulicField, HydraulicSeries
from .closure_durations_functions import first_value


@dataclass(frozen=True)
class POEvent:
    """Observed event with valid series or an explicit unusable reason."""

    identity: EventIdentity
    series: HydraulicSeries | None
    error: str | None


def iter_po_closure_events(
    data: DataFrame | BaseProcessor,
    *,
    measurement_type: str,
    field: HydraulicField,
    source_complete: bool = False,
) -> Iterator[POEvent]:
    """Group one measured PO field into closure events without changing the source.

    Parameters
    ----------
    data : DataFrame or BaseProcessor
        PO observations with Type, Location, Time in hours and Value in field units. A
        processor supplies its own file health and rejection evidence.
    measurement_type : str
        Type to match ignoring case. The caller must select the correct physical
        quantity.
    field : str
        Target field, either discharge in m³/s, depth in m or velocity in m/s. Values
        are assigned without unit conversion.
    source_complete : bool, optional
        For a bare frame, confirm upstream observations were complete. This cannot
        override a failed processor.

    Yields
    ------
    POEvent
        Identity and series for a usable group, or an error with no series for a failed
        source or invalid group.

    Raises
    ------
    ValueError
        If the frame lacks evidence of completeness or required columns, or
        the processor type or target field is unsupported.

    Notes
    -----
    Grouping uses location and available directory, run, AEP, duration and
    temporal pattern labels. A mix of file paths in a group is ambiguous.
    An absent group supplies no evidence of a dry event. Use aligned
    HydraulicSeries directly for multivariate inputs.

    Examples
    --------
    >>> import pandas as pd
    >>> from ryan_library.functions.tuflow.roadway_closure_po import iter_po_closure_events
    >>> frame = pd.DataFrame({"Type": ["Flow"], "Location": ["A"], "Time": [0], "Value": [-99999]})
    >>> events = iter_po_closure_events(frame, measurement_type="Flow", field="discharge", source_complete=True)
    >>> event = next(events)
    >>> event.series is None and bool(event.error)
    True
    """
    if isinstance(data, BaseProcessor):
        if data.data_type != "PO":
            msg = "Closure adapter requires a PO processor"
            raise ValueError(msg)
        source = str(data.file_path.absolute())
        directory = str(data.file_path.absolute().parent)
        if not data.processed or data.input_health != "OK" or data.rejected_samples:
            identity = EventIdentity(source, "", source_directory=directory)
            reason = f"Unusable PO source: {data.input_health}; rejected samples={data.rejected_samples}"
            yield POEvent(identity, None, reason)
            return
        po_df = data.df
        if "path" not in po_df.columns:
            po_df = po_df.assign(path=source)
        if "directory_path" not in po_df.columns:
            po_df = po_df.assign(directory_path=directory)
    else:
        if not source_complete:
            msg = "Bare PO frames require verified complete source observations"
            raise ValueError(msg)
        po_df = data
    yield from _iter_complete_po_groups(po_df, measurement_type=measurement_type, field=field)


def _iter_complete_po_groups(po_df: DataFrame, *, measurement_type: str, field: HydraulicField) -> Iterator[POEvent]:
    """Preserve grouping and refuse ambiguous multi-file event identities."""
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
