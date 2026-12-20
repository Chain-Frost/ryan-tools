"""Single-file working-set PO export and sampled closure reduction.

Reuse the processor, discovery, snapshot and sampled-closure contracts without
materialising a collection of full time series. Each input CSV still requires
whole-file validation and may be large. This is a serial, bounded-file-count
alternative to the existing parallel collection workflows.
"""

__lazy_modules__: list[str] = ["pandas"]

from bisect import bisect_left, bisect_right
from collections.abc import Collection, Iterable, Iterator
from math import isfinite
from pathlib import Path

import pandas as pd
from loguru import logger
from pandas import DataFrame

from ...classes.suffixes_and_dtypes import SuffixesConfig
from ...functions.tuflow.closure_durations_functions import calculate_threshold_durations, summarise_results
from ...functions.tuflow.tuflow_common import collect_files, process_file
from ...processors.tuflow.base_processor import BaseProcessor
from ...processors.tuflow.parquet_bundle import write_processor_stream

_EVENT_COLUMNS = ["out_path", "trim_runcode", "Location", "AEP", "Duration", "TP"]
_SAMPLED_REDUCTION_BATCH_ROWS = 65_536


def _iter_po_processors(paths: Iterable[Path], locations: Collection[str] | None) -> Iterator[BaseProcessor]:
    selected = BaseProcessor.normalize_locations(locations=locations)
    files = collect_files(paths, ["PO"], SuffixesConfig.get_instance())
    for path in sorted(files):
        processor = process_file(path, entity_filters=selected or None)
        if processor is None or processor.input_health in {"INVALID", "IO_FAILURE", "INCOMPLETE"}:
            message = f"PO input failed validation: {path}; see processor diagnostics"
            raise ValueError(message)
        if processor.filtered_empty:
            del processor
            continue
        if not processor.processed or processor.df.empty or processor.data_type != "PO":
            message = f"PO input did not produce a usable partition: {path}"
            raise ValueError(message)
        yield processor
        del processor


def export_po_parquet(
    paths: Iterable[Path], destination: Path | str, *, locations: Collection[str] | None = None
) -> int:
    """Write selected full-resolution PO samples to one Parquet member per input.

    Return the partition count; a valid selection with no retained files raises
    ValueError without publishing an empty or partial directory. Existing
    destinations are never overwritten.
    """
    return write_processor_stream(_iter_po_processors(paths, locations), destination)


def _reduce_po_file(frame: DataFrame, thresholds: list[float], measurement_type: str) -> DataFrame:
    """Keep each location intact while bounding temporary reduction frames."""
    if len(frame) <= _SAMPLED_REDUCTION_BATCH_ROWS:
        return calculate_threshold_durations(frame, thresholds, measurement_type)

    # The PO parser sorts rows by location; each location is one contiguous
    # block. Search the existing column so batch planning needs no row index.
    positions = range(len(frame))
    locations = frame["Location"].iloc
    measurement = measurement_type.lower()
    found_measurement = False
    frames: list[DataFrame] = []
    start = 0
    while start < len(frame):
        stop = min(start + _SAMPLED_REDUCTION_BATCH_ROWS, len(frame))
        if stop < len(frame) and locations[stop - 1] == locations[stop]:
            location = locations[stop]
            stop = bisect_left(positions, location, lo=start, hi=stop, key=locations.__getitem__)
            if stop == start:
                # The first location alone exceeds the target. Its complete
                # sample sequence is required for the exact event reduction.
                stop = bisect_right(positions, location, lo=start, key=locations.__getitem__)
        batch = frame.iloc[start:stop]
        if any(str(name).strip().lower() == measurement for name in batch["Type"].unique()):
            found_measurement = True
            reduced = calculate_threshold_durations(batch, thresholds, measurement_type)
            if not reduced.empty:
                frames.append(reduced)
        start = stop
    if not found_measurement:
        logger.warning("No PO rows found for measurement type '{}'. Skipping.", measurement_type)
    return pd.concat(frames, ignore_index=True) if frames else DataFrame()


def build_sampled_po_closure_tables(
    paths: Iterable[Path],
    thresholds: list[float],
    *,
    measurement_type: str = "Flow",
    locations: Collection[str] | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Reduce each PO file before assembling the exact sampled-event population.

    Uses the existing sampled count and timestep definition. Large files are
    reduced in batches of complete locations after parsing. Refuse duplicate
    event groups across files, which could not be
    independently reduced. All TP observations remain available to the shared
    summary; no approximate or partition-median statistics are introduced.
    Returns compact duration observations and the standard summary.
    """
    if not all(isfinite(threshold) for threshold in thresholds):
        message = "Sampled closure thresholds must be finite numbers"
        raise ValueError(message)
    frames: list[DataFrame] = []
    seen: set[tuple[object, ...]] = set()
    for processor in _iter_po_processors(paths, locations):
        reduced = _reduce_po_file(processor.df, thresholds, measurement_type)
        del processor
        if reduced.empty:
            continue
        keys = set(reduced[_EVENT_COLUMNS].drop_duplicates().itertuples(index=False, name=None))
        if seen.intersection(keys):
            message = "Duplicate PO event group across source files; sampled reduction requires unique run identity"
            raise ValueError(message)
        seen.update(keys)
        frames.append(reduced)
    if not frames:
        return DataFrame(), summarise_results(DataFrame())
    observations = pd.concat(frames, ignore_index=True)
    # Match the legacy group ordering and keep user threshold ordering within
    # each event, including repeated thresholds.
    observations = observations.sort_values(_EVENT_COLUMNS, kind="stable", ignore_index=True)
    return observations, summarise_results(observations)
