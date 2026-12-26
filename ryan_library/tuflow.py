"""Load selected TUFLOW results once for several analyses, optionally reusing native snapshots."""

from __future__ import annotations

import os
from collections.abc import Collection
from pathlib import Path

from .classes.suffixes_and_dtypes import SuffixesConfig
from .functions.file_verification import has_linked_component
from .functions.tuflow._cache_policy import (
    COLLECTION_CACHE_DIRECTORY,
    CacheMode,
    collection_cache_key,
    validate_cache_mode,
)
from .functions.tuflow.tuflow_common import collect_files, process_file, require_valid_result
from .processors.tuflow.base_processor import BaseProcessor
from .processors.tuflow.parquet_bundle import processing_identity, read_collection_bundle, write_collection_bundle
from .processors.tuflow.processor_collection import ProcessorCollection
from .processors.tuflow.source_fingerprint import source_signature


def _restore_cached_source(target: Path, source: Path, identity: str) -> BaseProcessor:
    saved = read_collection_bundle(target, _processing_identity=identity)
    if len(saved.processors) != 1:
        msg = f"Expected exactly one complete processor in {target}"
        raise ValueError(msg)
    restored = saved.processors[0]
    if (
        restored.resolved_file_path != source
        or restored.entity_filter
        or restored.applied_entity_filter
        or restored.applied_location_filter
        or not restored.include_path_columns
        or saved.basic_info_lookup is not None
    ):
        msg = f"Cached processor does not match the full input: {source}"
        raise ValueError(msg)
    return require_valid_result(source, restored)


def _load_source(source: Path, mode: CacheMode, root: Path | None, identity: str) -> BaseProcessor:
    signature = source_signature(source) if root is not None else None
    target = root / collection_cache_key(identity, signature) if root is not None and signature is not None else None
    if target is not None and (mode == "readonly" or (mode == "auto" and os.path.lexists(target))):
        return _restore_cached_source(target, source, identity)
    processor = require_valid_result(source, process_file(source))
    if target is not None and not processor.df.empty:
        if processor.source_at_processing != signature:
            msg = f"Input changed before processing: {source}"
            raise ValueError(msg)
        snapshot = ProcessorCollection()
        snapshot.add_processor(processor)
        try:
            write_collection_bundle(snapshot, target, overwrite=mode == "refresh", _processing_identity=identity)
        except FileExistsError:
            if mode != "auto":
                raise
            return _restore_cached_source(target, source, identity)
    return processor


def load_results(
    paths: Collection[str | Path],
    data_types: Collection[str],
    *,
    locations: Collection[str] | None = None,
    cache_mode: CacheMode = "off",
    cache_directory: str | Path = ".ryan-tools",
) -> ProcessorCollection:
    """Discover current sources on every call and return the native, reusable collection.

    Processing is serial and strict. Failed inputs, invalid snapshots and selections with
    only rejected data stop the operation. Location filtering runs after loading so one
    snapshot can serve multiple queries. A selection with no matching locations is skipped.
    Only use trusted local cache directories. Source identity uses file metadata, not content hashes.
    """
    validate_cache_mode(cache_mode)
    if isinstance(paths, (str, bytes)) or isinstance(data_types, str) or isinstance(locations, str):
        msg = "Pass paths, data_types and locations as collections, not individual strings."
        raise TypeError(msg)
    root = None
    identity = ""
    if cache_mode != "off":
        root = Path(cache_directory).expanduser().absolute() / COLLECTION_CACHE_DIRECTORY
        if has_linked_component(root):
            msg = f"Refusing a linked cache directory: {root}"
            raise ValueError(msg)
        identity = processing_identity()
    files = collect_files([Path(path) for path in paths], data_types, SuffixesConfig.get_instance())
    collection = ProcessorCollection()
    for source in sorted(files):
        collection.add_processor(_load_source(source.absolute(), cache_mode, root, identity))
    for processor in collection.processors:
        if processor.source_at_processing != source_signature(processor.resolved_file_path):
            msg = f"Input changed while assembling results: {processor.file_path}"
            raise ValueError(msg)
    if locations:
        loaded = tuple(collection.processors)
        collection.filter_locations(locations)
        for processor in loaded:
            require_valid_result(processor.file_path, processor)
    if root is not None and processing_identity() != identity:
        msg = "TUFLOW processing code or registry changed while loading results. Run the load again."
        raise ValueError(msg)
    return collection
