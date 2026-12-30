# ryan_library/orchestrators/tuflow/closure_durations.py
"""Orchestrator for computing closure durations from TUFLOW PO processors.

This script:
1. Loads native PO CSVs or, in interval mode, a verified PO Parquet snapshot.
2. Optionally filters locations using `ProcessorCollection`.
3. Calculates exceedance durations per threshold and location.
4. Summarises results (median/mean stats) and exports Excel/Parquet artefacts.

Heavy lifting lives in ``ryan_library.functions.tuflow.closure_durations_functions``;
this module wires the pieces together and handles I/O/logging.
"""

__lazy_modules__ = ["pandas"]

from collections.abc import Iterable
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import Literal

from loguru import logger
from pandas import DataFrame

from ...classes.suffixes_and_dtypes import Config
from ...functions import ensemble_settings as params
from ...functions.excel_export import ExcelExporter, ExportContent, RawTableExport, build_data_dictionary
from ...functions.live_dashboard import LiveWorkflowDashboard
from ...functions.loguru_helpers import setup_logger
from ...functions.pandas.median_calc import closure_policy
from ...functions.tuflow.closure_durations_functions import (
    calculate_threshold_durations,
    collect_po_data,
    summarise_results,
    validate_sampled_thresholds,
)
from ...functions.tuflow.roadway_closure_reports import POIntervalOptions, build_po_interval_tables
from ...functions.tuflow.tuflow_common import (
    TUFLOW_CSV_DASHBOARD_COLUMNS,
    FileBatchProgress,
    bulk_read_and_merge_tuflow_csv,
    log_failed_inputs,
)
from ...processors.tuflow.base_processor import BaseProcessor
from ...processors.tuflow.processor_collection import ProcessorCollection

# Aliases used for testing/mocking
_collect_po_data = collect_po_data
_calculate_threshold_durations = calculate_threshold_durations


def _selection_options(
    paths: Iterable[Path] | None,
    interval_options: POIntervalOptions | None,
    po_parquet_snapshot: Path | None,
    median_rank: params.MedianRank | None,
    statistic: params.Statistic | None,
    representative: params.Representative | None,
    critical_ranking: params.CriticalRanking | None,
) -> params.Policy | POIntervalOptions:
    if po_parquet_snapshot is not None and (paths is not None or interval_options is None):
        msg = "A PO Parquet snapshot requires interval mode and replaces native CSV paths"
        raise ValueError(msg)
    if interval_options is None:
        return closure_policy(
            median_rank, statistic=statistic, representative=representative, critical_ranking=critical_ranking
        )
    if median_rank is not None:
        msg = "median_rank applies only to sampled closure reports"
        raise ValueError(msg)
    if all(setting is None for setting in (statistic, representative, critical_ranking)):
        return interval_options
    annualisation = interval_options.annualisation
    if annualisation is None:
        msg = "Interval selection settings require an explicit annualisation cohort"
        raise ValueError(msg)
    return replace(
        interval_options,
        annualisation=replace(
            annualisation,
            statistic=annualisation.statistic if statistic is None else statistic,
            representative=annualisation.representative if representative is None else representative,
            critical_ranking=annualisation.critical_ranking if critical_ranking is None else critical_ranking,
        ),
    )


def run_closure_durations(
    paths: Iterable[Path] | None = None,
    thresholds: list[float] | None = None,
    *,
    data_type: str = "Flow",
    allowed_locations: tuple[str, ...] | None = None,
    log_level: str = "INFO",
    export_mode: Literal["excel", "parquet", "both"] = "excel",
    use_live_dashboard: bool = True,
    live_refresh_per_second: float = 2.0,
    live_max_rows: int = 10,
    interval_options: POIntervalOptions | None = None,
    po_parquet_snapshot: Path | None = None,
    median_rank: params.MedianRank | None = None,
    statistic: params.Statistic | None = None,
    representative: params.Representative | None = None,
    critical_ranking: params.CriticalRanking | None = None,
) -> bool:
    """Process PO closure durations with a dashboard that lasts through export.

    The legacy raw tables and selected formatted reports remain one protected
    publication batch. Shared per-file outcomes prevent publication of a partial
    input population; hydraulic validity is owned by the processor contract.
    Explicit interval_options selects a separate interval/annualisation report.
    Sampled mode defaults to the actual upper-middle event. Selection settings
    also apply to interval mode when a complete annualisation cohort is declared.
    A Parquet snapshot replaces CSV discovery in interval mode. Trust only
    snapshots from the PO collection writer and retain the original native files
    for the existing source-freshness verification.
    """
    selection = _selection_options(
        paths, interval_options, po_parquet_snapshot, median_rank, statistic, representative, critical_ranking
    )
    if paths is None:
        paths = [Path.cwd()]
    if thresholds is None:
        values: set[int] = set(list(range(1, 10)) + list(range(10, 100, 2)) + list(range(100, 2100, 10)))
        thresholds = [float(v) for v in values]
    if isinstance(selection, params.Policy):
        validate_sampled_thresholds(thresholds)
    normalized_locations = BaseProcessor.normalize_locations(locations=allowed_locations)
    batch_progress = FileBatchProgress()
    dashboard = LiveWorkflowDashboard(
        title="TUFLOW Closure Durations",
        subtitle=str(Path.cwd()),
        enabled=use_live_dashboard,
        refresh_per_second=live_refresh_per_second,
        max_rows=live_max_rows,
        columns=TUFLOW_CSV_DASHBOARD_COLUMNS,
        clear_before_exit=True,
    )

    with setup_logger(
        console_log_level=log_level,
        console_in_parent=use_live_dashboard and dashboard.console.is_terminal,
    ) as log_queue:
        with dashboard, log_queue.drain_console_on_exit():
            try:
                if po_parquet_snapshot is not None and isinstance(selection, POIntervalOptions):
                    dashboard.set_phase("Restoring PO snapshot")
                    snapshot = _read_po_snapshot(po_parquet_snapshot)
                    _run_interval_report(snapshot, normalized_locations, data_type, selection, export_mode, dashboard)
                    return True
                dashboard.set_phase("Discovering")
                collection: ProcessorCollection = bulk_read_and_merge_tuflow_csv(
                    paths_to_process=list(paths),
                    include_data_types=["PO"],
                    log_queue=log_queue,
                    batch_progress=batch_progress,
                    dashboard=dashboard if use_live_dashboard else None,
                )
                if batch_progress.failed or batch_progress.completed != batch_progress.scheduled:
                    log_failed_inputs(progress=batch_progress, context="Closure-duration report")
                    msg = (
                        f"Closure-duration report: {batch_progress.failed}/{batch_progress.scheduled} input(s) failed; "
                        f"{batch_progress.completed} completed; report not exported"
                    )
                    raise RuntimeError(msg)
                if isinstance(selection, POIntervalOptions):
                    _run_interval_report(collection, normalized_locations, data_type, selection, export_mode, dashboard)
                    return True
                _run_sampled_report(
                    collection,
                    normalized_locations,
                    thresholds,
                    data_type,
                    export_mode,
                    dashboard,
                    policy=selection,
                )
                return True
            except KeyboardInterrupt:
                dashboard.finish(outcome="INTERRUPTED", detail="processing interrupted")
                raise
            except Exception:
                logger.exception("Closure duration workflow failed during processing or export.")
                dashboard.finish(outcome="FAILED", detail="processing or export failed")
                raise


def _read_po_snapshot(directory: Path) -> ProcessorCollection:
    # Restore all PO processors before selection so it cannot conceal unhealthy inputs.
    collection = ProcessorCollection.from_parquet(directory, data_types=("PO",))
    if not collection.processors:
        msg = f"PO Parquet snapshot has no PO processors: {directory}"
        raise ValueError(msg)
    if any(
        not {"path", "directory_path"}.issubset(processor.df.columns)
        for processor in collection.processors
        if not processor.df.empty
    ):
        msg = f"PO Parquet snapshot must retain original source path and directory columns: {directory}"
        raise ValueError(msg)
    return collection


def _run_sampled_report(
    collection: ProcessorCollection,
    normalized_locations: frozenset[str],
    thresholds: list[float],
    data_type: str,
    export_mode: Literal["excel", "parquet", "both"],
    dashboard: LiveWorkflowDashboard,
    *,
    policy: params.Policy,
) -> None:
    """Preserve the legacy sampled calculation, summary, and output names."""
    if normalized_locations:
        collection.filter_locations(locations=normalized_locations)
    if not collection.processors:
        logger.warning("No PO CSV files were processed.")
        dashboard.finish(outcome="SKIPPED", detail="no PO processors; no report generated")
        return

    dashboard.set_phase("Aggregating")
    po_df: DataFrame = _collect_po_data(collection=collection)
    if po_df.empty:
        logger.warning("PO processors returned no data. Skipping export.")
        dashboard.finish(outcome="SKIPPED", detail="no PO rows; no report generated")
        return

    result_df: DataFrame = _calculate_threshold_durations(
        po_df=po_df,
        thresholds=thresholds,
        measurement_type=data_type,
    )
    if result_df.empty:
        logger.warning("No hydrograph data processed.")
        dashboard.finish(outcome="SKIPPED", detail="no exceedance rows; no report generated")
        return

    timestamp: str = datetime.now().strftime("%Y%m%d-%H%M")
    summary_df: DataFrame = summarise_results(
        df=result_df,
        statistic=policy.statistic,
        representative=policy.representative,
        critical_ranking=policy.critical_ranking,
    )
    summary_df["AEP_sort_key"] = summary_df["AEP"].str.extract(r"([0-9]*\.?[0-9]+)")[0].astype(dtype=float)
    summary_df = summary_df.sort_values(by=["Path", "Location", "ThresholdFlow", "AEP_sort_key"], ignore_index=True)
    summary_df = summary_df.drop(columns="AEP_sort_key")
    dashboard.set_phase("Exporting")
    _export_closure_duration_artifacts(
        durations_df=result_df,
        summary_df=summary_df,
        timestamp=timestamp,
        export_mode=export_mode,
        policy=policy,
        measurement_type=data_type,
    )
    logger.info("Closure duration export complete.")
    dashboard.finish(outcome="SUCCESS", detail=f"{len(result_df)} duration row(s) exported")


def _export_closure_duration_artifacts(
    *,
    durations_df: DataFrame,
    summary_df: DataFrame,
    timestamp: str,
    export_mode: Literal["excel", "parquet", "both"],
    median_rank: params.MedianRank | None = None,
    policy: params.Policy | None = None,
    measurement_type: str = "Flow",
) -> None:
    """Export legacy raw tables and selected reports in one protected batch."""
    frames: list[DataFrame] = []
    sheet_names: list[str] = []
    if not durations_df.empty:
        frames.append(durations_df)
        sheet_names.append("Duration_Exceedance")
    if not summary_df.empty:
        frames.append(summary_df)
        sheet_names.append("Summary")

    if not frames:
        logger.warning("No closure duration results to export.")
        return

    file_label: str = f"{timestamp}_closure_durations"
    export_dict: dict[str, ExportContent] = {file_label: {"dataframes": frames, "sheets": sheet_names}}
    expected_units = Config.get_instance().data_types["PO"].expected_measurement_units
    # Match the sampled calculation's case-insensitive Type selection.
    matching_units = {unit for name, unit in expected_units.items() if name.lower() == measurement_type.lower()}
    threshold_unit = next(iter(matching_units)) if len(matching_units) == 1 else "Unknown"
    metadata = {
        "Workflow": "Closure durations",
        "Threshold Type": f"PO measurement type {measurement_type!r}.",
        "Expected threshold unit": threshold_unit,
        "Threshold unit evidence": "Processor expectation only. Thresholds use the source measurements as supplied.",
    }
    raw_exports: list[RawTableExport] = []
    if not durations_df.empty:
        dictionary = build_data_dictionary(sheet_frames={"Duration_Exceedance": durations_df}, metadata_rows=metadata)
        raw_exports.extend(
            (
                RawTableExport(f"{timestamp}_durex.parquet.gzip", durations_df, "parquet"),
                RawTableExport(f"{timestamp}_durex.csv", durations_df, "csv"),
                RawTableExport(f"{timestamp}_durex_data-dictionary.csv", dictionary, "csv"),
            )
        )
    policy = closure_policy(median_rank) if policy is None else policy
    statistic_label = policy.statistic.value.replace("_", "-")
    representative_label = policy.representative.value.replace("_", "-")
    if not summary_df.empty:
        central_description = f"Calculated {statistic_label} closure hours."
        if policy.statistic in (params.STAT.MEDIAN_LOWER, params.STAT.MEDIAN_UPPER):
            middle = "lower-middle" if policy.statistic == params.STAT.MEDIAN_LOWER else "upper-middle"
            central_description = f"Actual {middle} temporal-pattern closure duration."
        metadata.update(
            {
                "Central_Value": (
                    f"{central_description} "
                    "Zeroes count and non-finite results are excluded. Equal values use temporal-pattern label order."
                ),
                "Critical_Duration": (
                    f"Storm duration with the largest {policy.critical_ranking} value. Equal results keep the first duration "
                    "in sorted duration-label order."
                ),
                "Average_Value": "Arithmetic mean of finite results at the selected storm duration, including zeroes.",
                "Critical_Tp": f"Adopted temporal pattern using {representative_label}, blank when none is selected.",
                "Closest_Tpcrit and Closest_Value": "Adopted temporal pattern and its observed closure hours.",
                "Critical_Ranking_Value": "Closure hours compared across storm durations.",
            }
        )
    ExcelExporter().export_dataframes(
        export_dict=export_dict,
        output_directory=Path.cwd(),
        export_mode=export_mode,
        parquet_compression="gzip",
        literal_text=True,
        include_data_dictionary=True,
        data_dictionary_metadata=metadata,
        raw_exports=raw_exports,
    )
    if not summary_df.empty and export_mode in ("parquet", "both"):
        logger.info(
            "Closure summary reports {} closure hours and uses {} to rank storm durations. "
            "The adopted temporal pattern uses {}. "
            "Average_Value is the arithmetic mean at the selected duration, including zeroes. "
            "Closest_Tpcrit and Closest_Value identify the representative and its observed closure hours.",
            policy.statistic,
            policy.critical_ranking,
            policy.representative,
        )


def _run_interval_report(
    collection: ProcessorCollection,
    locations: frozenset[str],
    measurement_type: str,
    options: POIntervalOptions,
    export_mode: Literal["excel", "parquet", "both"],
    dashboard: LiveWorkflowDashboard,
) -> None:
    """Reuse shared PO discovery and protected table publication."""
    invalid = [
        str(processor.file_path)
        for processor in collection.processors
        if not processor.processed or processor.input_health != "OK" or processor.rejected_samples
    ]
    if invalid:
        msg = f"Interval mode refuses partial or invalid PO sources: {', '.join(invalid)}"
        raise ValueError(msg)
    if locations:
        collection.filter_locations(locations=locations)
    if not collection.processors:
        if options.annualisation is not None:
            msg = "No PO events available for the declared annualisation cohort"
            raise ValueError(msg)
        dashboard.finish(outcome="SKIPPED", detail="no PO events; no report generated")
        return
    dashboard.set_phase("Aggregating")
    tables = build_po_interval_tables(
        _collect_po_data(collection=collection),
        measurement_type=measurement_type,
        options=options,
        source_complete=True,
    )
    timestamp = datetime.now().strftime("%Y%m%d-%H%M")
    dashboard.set_phase("Exporting")
    export_dict: dict[str, ExportContent] = {
        "closure_intervals": {"dataframes": list(tables.values()), "sheets": list(tables)}
    }
    raw_exports = [
        raw
        for name, frame in tables.items()
        for raw in (
            RawTableExport(f"{timestamp}_{name.lower()}.csv", frame, "csv"),
            RawTableExport(f"{timestamp}_{name.lower()}.parquet.gzip", frame, "parquet"),
        )
    ]
    ExcelExporter().export_dataframes(
        export_dict=export_dict,
        output_directory=Path.cwd(),
        export_mode=export_mode,
        parquet_compression="gzip",
        literal_text=True,
        include_data_dictionary=True,
        data_dictionary_metadata={"Workflow": "Roadway closure intervals"},
        raw_exports=raw_exports,
    )
    logger.info("Interval report export complete.")
    dashboard.finish(outcome="SUCCESS", detail=f"{len(tables['Closure_Events'])} closure event(s) exported")
