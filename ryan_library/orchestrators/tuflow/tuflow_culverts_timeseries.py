# ryan_library/orchestrators/tuflow/tuflow_culverts_timeseries.py
"""Merge TUFLOW Culvert Timeseries.

This module combines "1d_timeseries" style CSV data (e.g., flow over time for culverts).
It leverages `combine_1d_timeseries` from `ProcessorCollection` to produce a consolidated
timeseries dataset.
"""

__lazy_modules__ = ["pandas"]

from collections.abc import Collection
from pathlib import Path
from typing import Literal

import pandas as pd

from ...functions.excel_export import ExcelExporter
from ...functions.loguru_helpers import setup_logger
from ...functions.tuflow.tuflow_common import CombinationRun, bulk_read_and_merge_tuflow_csv
from ...processors.tuflow.processor_collection import ProcessorCollection
from ._combination_workflow import CulvertCombination, execute_culvert_combination

DEFAULT_DATA_TYPES: tuple[str, ...] = ("Q", "V", "H", "CF", "Chan", "EOF")
ACCEPTED_DATA_TYPES: frozenset[str] = frozenset(DEFAULT_DATA_TYPES)


def _aggregate(collection: ProcessorCollection) -> list[pd.DataFrame]:
    return [collection.combine_1d_timeseries()]


_SPEC = CulvertCombination(
    title="Culvert timeseries",
    data_types=DEFAULT_DATA_TYPES,
    prefix="1d_timeseries_data",
    sheets=("1d_timeseries_data",),
    metric="Timeseries rows",
    aggregate=_aggregate,
)


def combine_culvert_timeseries(
    paths_to_process: list[Path],
    include_data_types: Collection[str] | None = None,
    console_log_level: str | None = None,
    locations_to_include: Collection[str] | None = None,
    output_dir: Path | None = None,
    export_mode: Literal["excel", "parquet", "both"] = "excel",
    *,
    use_live_dashboard: bool = True,
    live_refresh_per_second: float = 2.0,
    live_max_rows: int = 10,
    log_file: str | None = None,
    file_log_level: str = "INFO",
    run_details: CombinationRun | None = None,
) -> bool:
    """Combine selected culvert results and return whether all inputs were processed."""
    return execute_culvert_combination(
        spec=_SPEC,
        paths_to_process=paths_to_process,
        include_data_types=include_data_types,
        locations_to_include=locations_to_include,
        console_log_level=console_log_level,
        output_dir=output_dir,
        export_mode=export_mode,
        use_live_dashboard=use_live_dashboard,
        live_refresh_per_second=live_refresh_per_second,
        live_max_rows=live_max_rows,
        log_file=log_file,
        file_log_level=file_log_level,
        run_details=run_details,
        setup_logging=setup_logger,
        read_collection=bulk_read_and_merge_tuflow_csv,
        create_exporter=ExcelExporter,
    )


# Preserve the established library entry point for existing callers.
main_processing = combine_culvert_timeseries
