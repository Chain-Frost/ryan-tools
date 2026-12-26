# ryan_library/orchestrators/rorb/closure_durations.py
"""Coordinate RORB threshold-exceedance processing and exports."""

__lazy_modules__ = ["pandas"]

import os
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from multiprocessing import Pool
from pathlib import Path

import pandas as pd
from loguru import logger
from pandas import DataFrame

from ...functions import ensemble_settings as params
from ...functions.excel_export import ExcelExporter, RawTableExport
from ...functions.loguru_helpers import LogQueue, finish_worker_pool, setup_logger, worker_initializer
from ...functions.pandas.median_calc import closure_policy, summarise_closure_group
from ...functions.RORB._pyrorb import require_result_readers
from ...functions.RORB.read_rorb_files import (
    analyze_hydrograph,
    find_batch_files,
    parse_batch_output,
    validate_flow_thresholds,
)


@dataclass(slots=True, frozen=True)
class HydrographJob:
    """Picklable inputs for one RORB hydrograph analysis."""

    aep: str
    duration: str
    tp: int
    csv_path: Path
    out_path: Path
    thresholds: tuple[float, ...]


def _analyze_job(job: HydrographJob) -> pd.DataFrame:
    """Analyze one hydrograph job in either the parent or a pool worker."""
    return analyze_hydrograph(
        aep=job.aep,
        duration=job.duration,
        tp=job.tp,
        csv_path=job.csv_path,
        out_path=job.out_path,
        thresholds=list(job.thresholds),
    )


def _collect_batch_data(paths: Iterable[Path]) -> pd.DataFrame:
    """Collect parsed run tables from all discovered batch outputs."""
    batch_files: list[Path] = find_batch_files(paths=paths)
    tables: list[DataFrame] = [parse_batch_output(batchout_file=path) for path in batch_files]
    populated_tables = [table for table in tables if not table.empty]
    return pd.concat(objs=populated_tables, ignore_index=True) if populated_tables else pd.DataFrame()


def _build_jobs(batch_df: pd.DataFrame, thresholds: list[float]) -> list[HydrographJob]:
    """Convert parsed batch rows into typed worker jobs."""
    if "csv" not in batch_df or batch_df["csv"].isna().any():
        msg = "Missing or ambiguous RORB CSV associations; inspect the batch before analysis"
        raise ValueError(msg)
    threshold_values = tuple(thresholds)
    return [
        HydrographJob(
            aep=str(row.AEP),
            duration=str(row.Duration),
            tp=int(float(str(row.TPat))),
            csv_path=Path(str(row.csv)),
            out_path=Path(str(row.Path)),
            thresholds=threshold_values,
        )
        for row in batch_df.itertuples(index=False)
    ]


def _worker_count(job_count: int, pool_size: int | None) -> int:
    """Return a safe worker count for the available jobs and CPUs."""
    if job_count < 1:
        return 1
    if pool_size is not None:
        if pool_size < 1:
            msg = "pool_size must be at least 1"
            raise ValueError(msg)
        return min(pool_size, job_count)
    available_workers: int = max((os.cpu_count() or 1) - 1, 1)
    return min(available_workers, job_count, 20)


def _process_hydrographs(
    batch_df: pd.DataFrame,
    thresholds: list[float],
    *,
    log_queue: LogQueue | None = None,
    pool_size: int | None = None,
) -> pd.DataFrame:
    """Analyze all hydrographs, using a process pool when beneficial."""
    jobs: list[HydrographJob] = _build_jobs(batch_df=batch_df, thresholds=thresholds)
    worker_count: int = _worker_count(job_count=len(jobs), pool_size=pool_size)
    logger.info("Processing {} RORB hydrographs with {} worker(s)", len(jobs), worker_count)

    if worker_count == 1:
        results: list[DataFrame] = [_analyze_job(job) for job in jobs]
    elif log_queue is None:
        with Pool(processes=worker_count) as pool:
            results = pool.map(func=_analyze_job, iterable=jobs)
    else:
        with Pool(
            processes=worker_count,
            initializer=worker_initializer,
            initargs=(log_queue,),
        ) as pool:
            results = pool.map(func=_analyze_job, iterable=jobs)
            finish_worker_pool(pool, log_queue)

    populated_results: list[DataFrame] = [result for result in results if not result.empty]
    return pd.concat(objs=populated_results, ignore_index=True) if populated_results else pd.DataFrame()


def _summarise_results(
    df: pd.DataFrame,
    *,
    median_rank: params.MedianRank | None = None,
    statistic: params.Statistic | None = None,
    representative: params.Representative | None = None,
    critical_ranking: params.CriticalRanking | None = None,
) -> pd.DataFrame:
    """Summarise each path, location, threshold, and AEP population.

    The central value and representative event are reported at the governing
    storm duration. Low and high are the extrema across all durations.
    """
    policy = closure_policy(
        median_rank, statistic=statistic, representative=representative, critical_ranking=critical_ranking
    )
    final_columns: list[str] = [
        "Path",
        "Location",
        "ThresholdFlow",
        "AEP",
        "Central_Value",
        "Critical_Duration",
        "Critical_Tp",
        "Low_Value",
        "High_Value",
        "Average_Value",
        "Closest_Tpcrit",
        "Closest_Value",
        "Statistic",
        "Representative",
        "Critical_Ranking",
        "Critical_Ranking_Value",
    ]
    rows: list[list[object]] = []
    grouped = df.groupby(["out_path", "Location", "ThresholdFlow", "AEP"], sort=False)
    for name, group in grouped:
        stats = summarise_closure_group(group, policy=policy)
        rows.append(
            [
                *name,
                stats.central_value,
                stats.duration,
                stats.representative_tp,
                stats.low,
                stats.high,
                stats.average,
                stats.representative_tp,
                stats.representative_value,
                policy.statistic.value,
                policy.representative.value,
                policy.critical_ranking.value,
                stats.ranking_value,
            ]
        )
    return pd.DataFrame(rows, columns=final_columns)


def _default_thresholds() -> list[float]:
    """Return the maintained, ascending default flow thresholds."""
    values: list[int] = [*range(1, 10), *range(10, 100, 2), *range(100, 2100, 10)]
    return [float(value) for value in values]


def run_closure_durations(
    paths: Iterable[Path] | None = None,
    thresholds: list[float] | None = None,
    log_level: str = "INFO",
    pool_size: int | None = None,
    *,
    median_rank: params.MedianRank | None = None,
    statistic: params.Statistic | None = None,
    representative: params.Representative | None = None,
    critical_ranking: params.CriticalRanking | None = None,
) -> None:
    """Process RORB ``batch.out`` files and export exceedance tables.

    Args:
        paths: Roots searched recursively. Defaults to the working directory.
        thresholds: A nonempty sequence of finite flow thresholds. Defaults to the maintained ascending set.
        log_level: Minimum console log level.
        pool_size: Worker count, or ``None`` to select one automatically.
        median_rank: Legacy default for both the statistic and the representative.
        statistic: Calculated measure of closure hours within each duration.
        representative: Rule for selecting an actual temporal pattern.
        critical_ranking: Compare durations by the calculated or representative value.
    """
    policy = closure_policy(
        median_rank, statistic=statistic, representative=representative, critical_ranking=critical_ranking
    )
    search_paths: list[Path] = list(paths) if paths is not None else [Path.cwd()]
    threshold_values = validate_flow_thresholds(_default_thresholds() if thresholds is None else thresholds)

    require_result_readers()
    with setup_logger(console_log_level=log_level) as log_queue:
        batch_df: DataFrame = _collect_batch_data(paths=search_paths)
        if batch_df.empty:
            logger.warning("No RORB batch.out data found.")
            return

        timestamp = datetime.now().strftime("%Y%m%d-%H%M")

        result_df: DataFrame = _process_hydrographs(
            batch_df=batch_df,
            thresholds=threshold_values,
            log_queue=log_queue,
            pool_size=pool_size,
        )
        if result_df.empty:
            logger.warning("No RORB hydrograph data processed.")
            return

        summary_df: DataFrame = _summarise_results(
            df=result_df,
            statistic=policy.statistic,
            representative=policy.representative,
            critical_ranking=policy.critical_ranking,
        )
        summary_df["AEP_sort_key"] = pd.to_numeric(
            summary_df["AEP"].astype(str).str.extract(r"([0-9]*\.?[0-9]+)")[0],
            errors="coerce",
        )
        summary_df = summary_df.sort_values(
            by=["Path", "Location", "ThresholdFlow", "AEP_sort_key", "AEP"],
            ignore_index=True,
        )
        summary_df = summary_df.drop(columns="AEP_sort_key")
        summary_path = f"{timestamp}_QvsTexc.csv"
        ExcelExporter().export_dataframes(
            {},
            raw_exports=(
                RawTableExport(f"{timestamp}_batchouts.csv", batch_df, "csv"),
                RawTableExport(f"{timestamp}_durex.parquet.gzip", result_df, "parquet", parquet_index=False),
                RawTableExport(f"{timestamp}_durex.csv", result_df, "csv"),
                RawTableExport(summary_path, summary_df, "csv"),
            ),
            parquet_compression="gzip",
        )
        logger.info(
            "{} reports {} closure hours and an optional {} temporal pattern. Critical duration ranks by {}. "
            "Zeroes count and non-finite results are excluded. "
            "Equal closure values follow input order. Equal critical values keep the first sorted duration. "
            "Average_Value is the arithmetic mean at the selected duration, including zeroes. "
            "Closest_Tpcrit and Closest_Value identify the representative and its observed closure hours.",
            summary_path,
            policy.statistic,
            policy.representative,
            policy.critical_ranking,
        )
        logger.success("RORB closure-duration processing complete")
