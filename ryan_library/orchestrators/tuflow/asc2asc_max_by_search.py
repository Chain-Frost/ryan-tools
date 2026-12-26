# ryan_library/orchestrators/tuflow/asc2asc_max_by_search.py
"""Create raster maximums from configurable file-search definitions."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from itertools import product
from pathlib import Path
from uuid import uuid4

from ryan_library.classes.tuflow_string_classes import TuflowStringParser
from ryan_library.functions.tuflow.asc_to_asc_raster_operations import NodataPolicy, source_output_paths
from ryan_library.functions.tuflow.asc_to_asc_runner import RasterOperationJob
from ryan_library.functions.tuflow.tuflow_result_naming import (
    format_user_template,
    result_type_from_parser,
    validate_output_filename,
)
from ryan_library.orchestrators.tuflow.asc_to_asc_batch import (
    DashboardOptions,
    plan_raster_operation_stage,
    run_raster_operation_stage,
)


@dataclass(slots=True, frozen=True)
class MaxSearch:
    """One input glob and its maximum-raster output filename."""

    label: str
    input_glob: str
    output_filename: str
    original_result_type: str | None = None


def build_max_searches(
    *,
    input_glob_template: str,
    output_filename_template: str,
    template_axes: Mapping[str, Sequence[object]],
    original_runs_only: bool = False,
) -> tuple[MaxSearch, ...]:
    """Expand arbitrary template axes into a Cartesian product of searches."""
    axis_names: tuple[str, ...] = tuple(template_axes)
    if not axis_names:
        msg = "At least one template axis must be configured"
        raise ValueError(msg)
    empty_axes: list[str] = [name for name in axis_names if not template_axes[name]]
    if empty_axes:
        msg = f"Template axes must not be empty: {', '.join(empty_axes)}"
        raise ValueError(msg)

    if original_runs_only and axis_names != ("result_type",):
        msg = "Original-run maximums require only a result_type axis"
        raise ValueError(msg)

    searches: list[MaxSearch] = []
    for combination in product(*(template_axes[name] for name in axis_names)):
        values: dict[str, object] = dict(zip(axis_names, combination, strict=True))
        label: str = ", ".join(f"{name}={value}" for name, value in values.items())
        searches.append(
            MaxSearch(
                label=label,
                input_glob=format_user_template(
                    template=input_glob_template,
                    values=values,
                    description="input glob template",
                ),
                output_filename=format_user_template(
                    template=output_filename_template,
                    values=values,
                    description="output filename template",
                ),
                original_result_type=str(values["result_type"]) if original_runs_only else None,
            )
        )
    return tuple(searches)


def _is_original_run(path: Path, result_type: str) -> bool:
    parser = TuflowStringParser(path)
    return (
        parser.aep is not None
        and parser.duration is not None
        and parser.tp is not None
        and result_type_from_parser(parser=parser, result_types=(result_type,)) is not None
    )


def _planned_outputs(
    searches: Sequence[MaxSearch], destination: Path, destination_directory: Path
) -> tuple[list[Path], set[Path]]:
    """Validate all destinations before any search is admitted."""
    output_files: list[Path] = []
    seen_outputs: set[Path] = set()
    for search in searches:
        glob_path = Path(search.input_glob)
        if glob_path.is_absolute() or ".." in glob_path.parts:
            msg = f"Input glob must stay within the search root: {search.input_glob!r}"
            raise ValueError(msg)
        output_file = destination / validate_output_filename(search.output_filename)
        normalized_output = output_file.resolve()
        if output_file.is_symlink() or (output_file.exists() and not output_file.is_file()):
            msg = f"Output must be a regular file destination: {output_file}"
            raise ValueError(msg)
        if normalized_output in seen_outputs:
            msg = f"Multiple searches produce the same output: {output_file}"
            raise ValueError(msg)
        if normalized_output.parent != destination_directory:
            msg = f"Output must stay within the output root: {output_file}"
            raise ValueError(msg)
        seen_outputs.add(normalized_output)
        output_files.append(output_file)
    return output_files, seen_outputs


def _original_run_paths(paths: list[Path], result_type: str) -> list[Path]:
    selected: list[Path] = []
    for path in paths:
        if not _is_original_run(path, result_type):
            continue
        if path.stat().st_size == 0:
            msg = f"Original run raster is empty: {path}"
            raise ValueError(msg)
        selected.append(path)
    return selected


def _matched_paths(
    search: MaxSearch,
    search_root: Path,
    source_directory: Path,
    excluded_outputs: set[Path],
    excluded_subtree: Path | None,
) -> list[Path]:
    paths: list[Path] = []
    for path in sorted(search_root.glob(search.input_glob)):
        if not path.is_file():
            continue
        resolved = path.resolve()
        if resolved in excluded_outputs or (excluded_subtree is not None and resolved.is_relative_to(excluded_subtree)):
            continue
        if not resolved.is_relative_to(source_directory):
            msg = f"Input resolves outside the search root: {path}"
            raise ValueError(msg)
        paths.append(path)
    if search.original_result_type is not None:
        return _original_run_paths(paths, search.original_result_type)
    return paths


def _discover_jobs(
    searches: Sequence[MaxSearch],
    output_files: Sequence[Path],
    search_root: Path,
    source_directory: Path,
    excluded_outputs: set[Path],
    excluded_subtree: Path | None,
    nodata_policy: NodataPolicy,
    normalize_raster_row_direction: bool,
    write_source: bool,
) -> list[RasterOperationJob]:
    jobs: list[RasterOperationJob] = []
    original_inputs: set[Path] = set()
    for search, output_file in zip(searches, output_files, strict=True):
        input_files = _matched_paths(search, search_root, source_directory, excluded_outputs, excluded_subtree)
        if not input_files:
            msg = f"No rasters matched {search_root / search.input_glob}"
            raise FileNotFoundError(msg)
        if search.original_result_type is not None:
            for path in input_files:
                resolved = path.resolve()
                if resolved in original_inputs:
                    msg = f"Overlapping original-run searches: {path}"
                    raise ValueError(msg)
                original_inputs.add(resolved)
        jobs.append(
            RasterOperationJob(
                label=search.label,
                operation="-statMax",
                input_files=tuple(input_files),
                output_file=output_file,
                nodata_policy=nodata_policy,
                normalize_raster_row_direction=normalize_raster_row_direction,
                output_nodata_nan=search.original_result_type is not None or nodata_policy != "require_all",
                write_source=write_source,
            )
        )
    return jobs


def _excluded_output_paths(output_files: Sequence[Path], seen_outputs: set[Path], *, write_source: bool) -> set[Path]:
    """Reserve all generated paths before collecting inputs for the batch."""
    # A broad glob can match another job's old maximum as well as its source IDs.
    # All jobs in this stage must read only the original inputs, even on reruns.
    excluded_outputs = seen_outputs.copy()
    for output_file in output_files:
        source_path, legend_path = source_output_paths(str(output_file))
        for generated in (source_path, legend_path):
            resolved = generated.resolve()
            if write_source and resolved in excluded_outputs:
                msg = f"Multiple raster products target the same output: {generated}"
                raise ValueError(msg)
            excluded_outputs.add(resolved)
    return excluded_outputs


def discover_max_jobs(
    *,
    search_root: Path,
    searches: Sequence[MaxSearch],
    output_root: Path | None = None,
    nodata_policy: NodataPolicy = "require_all",
    normalize_raster_row_direction: bool = False,
    write_source: bool = False,
) -> list[RasterOperationJob]:
    """Resolve searches, excluding every planned output and separate output subtree."""
    search_root = search_root.absolute()
    destination = (output_root or search_root).absolute()
    if not search_root.is_dir():
        msg = f"Search root was not found: {search_root}"
        raise FileNotFoundError(msg)
    if not searches:
        msg = "No maximum searches were configured"
        raise ValueError(msg)
    if nodata_policy not in {"require_all", "zero", "exclude"}:
        msg = f"Unsupported NoData policy: {nodata_policy}"
        raise ValueError(msg)
    source_directory = search_root.resolve()
    destination_directory = destination.resolve()
    direct = any(search.original_result_type is not None for search in searches)
    if direct and destination_directory == source_directory:
        msg = "Original-run maximums require a separate output root"
        raise ValueError(msg)
    if destination.exists() and not destination.is_dir():
        msg = f"Output root is not a directory: {destination}"
        raise ValueError(msg)
    output_files, seen_outputs = _planned_outputs(searches, destination, destination_directory)
    excluded_outputs = _excluded_output_paths(output_files, seen_outputs, write_source=write_source)
    excluded_subtree = (
        destination_directory
        if destination_directory != source_directory and destination_directory.is_relative_to(source_directory)
        else None
    )
    return _discover_jobs(
        searches,
        output_files,
        search_root,
        source_directory,
        excluded_outputs,
        excluded_subtree,
        nodata_policy,
        normalize_raster_row_direction,
        write_source,
    )


def run_max_workflow(
    *,
    search_root: Path,
    searches: Sequence[MaxSearch],
    output_root: Path | None = None,
    nodata_policy: NodataPolicy = "require_all",
    normalize_raster_row_direction: bool = False,
    workers: int | None = None,
    cache_mb: int = 128,
    chunk_mb: int = 256,
    memory_budget_mb: int | None = None,
    gdal_threads: int | None = None,
    vsi_cache_mb: int = 0,
    report_phases: bool = True,
    dry_run: bool = False,
    write_source: bool = False,
    use_live_dashboard: bool = True,
    live_refresh_per_second: float = 2.0,
    live_max_rows: int = 10,
    live_use_alternate_screen: bool = False,
) -> int:
    """Validate, report, and optionally run configured raster-maximum jobs."""
    if workers is not None and workers < 1:
        print("ERROR: worker count must be at least 1")
        return 1
    if live_refresh_per_second <= 0 or live_max_rows < 1:
        print("ERROR: dashboard refresh and row values must be greater than zero")
        return 1
    try:
        jobs = discover_max_jobs(
            search_root=search_root,
            searches=searches,
            output_root=output_root,
            nodata_policy=nodata_policy,
            normalize_raster_row_direction=normalize_raster_row_direction,
            write_source=write_source,
        )
        plan = plan_raster_operation_stage(
            jobs=jobs,
            workers=workers,
            cache_mb=cache_mb,
            chunk_mb=chunk_mb,
            memory_budget_mb=memory_budget_mb,
            gdal_threads=gdal_threads,
            vsi_cache_mb=vsi_cache_mb,
        )
    except (OSError, ValueError) as error:
        print(f"ERROR: {error}")
        return 1

    output_nodata = ["NaN" if job.output_nodata_nan else "native default" for job in jobs]
    manifest = {
        "input_root": str(search_root.absolute()),
        "output_root": str((output_root or search_root).absolute()),
        "nodata_policy": nodata_policy,
        "output_nodata": output_nodata[0] if len(set(output_nodata)) == 1 else "per job",
        "normalize_raster_row_direction": normalize_raster_row_direction,
        "workers": plan.workers,
        "cache_mb": cache_mb,
        "chunk_mb": chunk_mb,
        "memory_budget_mb": plan.memory_budget_mb,
        "gdal_threads": plan.options.threads,
        "vsi_cache_mb": vsi_cache_mb,
        "jobs": [
            {
                "label": job.label,
                "input_glob": search.input_glob,
                "original_result_type": search.original_result_type,
                "output": str(job.output_file),
                "output_nodata": sentinel,
                "input_count": len(job.input_files),
                "inputs": [str(path) for path in job.input_files],
            }
            for search, job, sentinel in zip(searches, jobs, output_nodata, strict=True)
        ],
    }
    manifest_text = json.dumps(manifest, indent=2)
    for job in jobs:
        print(f"{job.label}: {len(job.input_files)} rasters; output = {job.output_file}; NoData = {nodata_policy}")
        if job.write_source:
            print(f"{job.label}: source raster and legend will also be exported")
    if dry_run:
        print(manifest_text)
        print(f"Dry run complete: {len(jobs)} maximum jobs resolved.")
        return 0

    try:
        if any(search.original_result_type is not None for search in searches):
            destination = jobs[0].output_file.parent
            destination.mkdir(parents=True, exist_ok=True)
            manifest_path = destination / f"raster_maximum_manifest_{uuid4().hex}.json"
            with manifest_path.open("x", encoding="utf-8") as handle:
                handle.write(manifest_text + "\n")
            print(f"Input selection manifest (planned jobs): {manifest_path}")
        summary = run_raster_operation_stage(
            jobs=jobs,
            stage_name="raster maximum",
            dashboard_title="Native Raster Maximums",
            dashboard_subtitle=str(search_root),
            workers=workers,
            dashboard_options=DashboardOptions(
                enabled=use_live_dashboard,
                refresh_per_second=live_refresh_per_second,
                max_rows=live_max_rows,
                use_alternate_screen=live_use_alternate_screen,
            ),
            cache_mb=cache_mb,
            chunk_mb=chunk_mb,
            memory_budget_mb=memory_budget_mb,
            gdal_threads=gdal_threads,
            vsi_cache_mb=vsi_cache_mb,
            report_phases=report_phases,
        )
    except (OSError, ValueError) as error:
        print(f"ERROR: {error}")
        return 1
    print(f"Finished maximum stage: {summary.succeeded} succeeded; {summary.failed} failed.")
    return 0 if summary.ok else 1
