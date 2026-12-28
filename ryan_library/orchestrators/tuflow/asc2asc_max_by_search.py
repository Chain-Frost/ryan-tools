# ryan_library/orchestrators/tuflow/asc2asc_max_by_search.py
"""Create raster maximums from configurable file-search definitions."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from itertools import product
from pathlib import Path

from ryan_library.functions.tuflow.asc_to_asc_runner import RasterOperationJob
from ryan_library.functions.tuflow.tuflow_result_naming import (
    format_user_template,
    validate_output_filename,
)
from ryan_library.orchestrators.tuflow.asc_to_asc_batch import (
    DashboardOptions,
    run_raster_operation_stage,
)

from ...functions.tuflow.asc_to_asc_raster_operations import source_output_paths


@dataclass(slots=True, frozen=True)
class MaxSearch:
    """One input glob and its maximum-raster output filename."""

    label: str
    input_glob: str
    output_filename: str


def build_max_searches(
    *,
    input_glob_template: str,
    output_filename_template: str,
    template_axes: Mapping[str, Sequence[object]],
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
            )
        )
    return tuple(searches)


def _excluded_output_paths(
    planned_outputs: Sequence[tuple[MaxSearch, Path]], seen_outputs: set[Path], *, write_source: bool
) -> set[Path]:
    """Reserve all generated paths before collecting inputs for the batch."""
    # A broad glob can match another job's old maximum as well as its source IDs.
    # All jobs in this stage must read only the original inputs, even on reruns.
    excluded_outputs = seen_outputs.copy()
    for _, output_file in planned_outputs:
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
    write_source: bool = False,
) -> list[RasterOperationJob]:
    """Resolve each configured glob into an independent maximum job."""
    if not search_root.is_dir():
        msg = f"Search root was not found: {search_root}"
        raise FileNotFoundError(msg)
    if not searches:
        msg = "No maximum searches were configured"
        raise ValueError(msg)

    planned_outputs: list[tuple[MaxSearch, Path]] = []
    seen_outputs: set[Path] = set()
    for search in searches:
        if Path(search.input_glob).is_absolute():
            msg = f"Input glob must be relative to the search root: {search.input_glob!r}"
            raise ValueError(msg)
        output_filename: str = validate_output_filename(search.output_filename)
        output_file: Path = search_root / output_filename
        normalized_output: Path = output_file.resolve()
        if normalized_output in seen_outputs:
            msg = f"Multiple searches produce the same output: {output_file}"
            raise ValueError(msg)
        seen_outputs.add(normalized_output)
        planned_outputs.append((search, output_file))

    excluded_outputs = _excluded_output_paths(planned_outputs, seen_outputs, write_source=write_source)
    jobs: list[RasterOperationJob] = []
    for search, output_file in planned_outputs:
        input_files: tuple[Path, ...] = tuple(
            sorted(
                path
                for path in search_root.glob(search.input_glob)
                if path.is_file() and path.resolve() not in excluded_outputs
            )
        )
        if not input_files:
            msg = f"No rasters matched {search_root / search.input_glob}"
            raise FileNotFoundError(msg)
        jobs.append(
            RasterOperationJob(
                label=search.label,
                operation="-statMax",
                input_files=input_files,
                output_file=output_file,
                write_source=write_source,
            )
        )
    return jobs


def run_max_workflow(
    *,
    search_root: Path,
    searches: Sequence[MaxSearch],
    workers: int | None = None,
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
        jobs: list[RasterOperationJob] = discover_max_jobs(
            search_root=search_root,
            searches=searches,
            write_source=write_source,
        )
    except (FileNotFoundError, ValueError) as error:
        print(f"ERROR: {error}")
        return 1

    for job in jobs:
        print(f"{job.label}: {len(job.input_files)} rasters; output = {job.output_file.name}")
        if job.write_source:
            print(f"{job.label}: source raster and legend will also be exported")
    if dry_run:
        print(f"Dry run complete: {len(jobs)} maximum jobs resolved.")
        return 0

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
    )
    print(f"Finished maximum stage: {summary.succeeded} succeeded; {summary.failed} failed.")
    return 0 if summary.ok else 1
