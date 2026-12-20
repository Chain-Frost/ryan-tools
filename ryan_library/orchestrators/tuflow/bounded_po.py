"""Single-file working-set PO export and sampled closure reduction.

Reuse the processor, discovery, snapshot and sampled-closure contracts without
materialising a collection of full time series. Each input CSV still requires
whole-file validation and may be large. This is a serial, bounded-file-count
alternative to the existing parallel collection workflows.
"""

__lazy_modules__: list[str] = ["pandas"]

from collections.abc import Collection, Iterable, Iterator
from math import isfinite
from pathlib import Path

import pandas as pd
from pandas import DataFrame

from ...classes.suffixes_and_dtypes import SuffixesConfig
from ...functions.tuflow.closure_durations_functions import calculate_threshold_durations, summarise_results
from ...functions.tuflow.tuflow_common import collect_files, process_file
from ...processors.tuflow.base_processor import BaseProcessor
from ...processors.tuflow.parquet_bundle import write_processor_stream

_EVENT_COLUMNS = ["out_path", "trim_runcode", "Location", "AEP", "Duration", "TP"]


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


def build_sampled_po_closure_tables(
    paths: Iterable[Path],
    thresholds: list[float],
    *,
    measurement_type: str = "Flow",
    locations: Collection[str] | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Reduce each PO file before assembling the exact sampled-event population.

    Uses the existing sample-count/timestep definition (not interpolated
    intervals). Refuse duplicate event groups across files, which could not be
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
        reduced = calculate_threshold_durations(processor.df, thresholds, measurement_type)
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
