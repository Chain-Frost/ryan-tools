"""Read and summarize ensemble RORB results stored as Parquet data."""

# moved from unsorted, not tested in production yet - 2026-08-20

import math
from collections.abc import Sequence
from pathlib import Path

import pandas as pd
from loguru import logger


def read_rorb_parquet(parquet_path: Path, columns: Sequence[str] | None = None) -> pd.DataFrame:
    """Read a RORB ensemble table without converting source units.

    Parameters
    ----------
    parquet_path : Path
        Existing Parquet file or dataset containing ensemble results.
    columns : sequence of str, optional
        Fields to load. Retain the run, station and event keys needed for grouping.

    Returns
    -------
    pandas.DataFrame
        Selected source rows and fields. The caller must establish the flow units
        and model clock from the source runs before combining datasets.

    Raises
    ------
    FileNotFoundError
        The supplied path does not exist. Reader errors propagate unchanged.
    """
    if not parquet_path.exists():
        msg = f"Parquet file not found: {parquet_path}"
        raise FileNotFoundError(msg)

    logger.info("Reading RORB parquet data from {}", parquet_path)
    try:
        df = pd.read_parquet(parquet_path, columns=list(columns) if columns is not None else None)
        return df
    except Exception as e:
        logger.error("Failed to read parquet file {}: {}", parquet_path, e)
        raise


def calculate_peak_flows(
    df: pd.DataFrame,
    group_cols: list[str],
    flow_col: str = "Flow",
    peak_flow_col_name: str = "PeakFlow",
) -> pd.DataFrame:
    """Select the largest signed sample in each RORB event group.

    Parameters
    ----------
    df : pandas.DataFrame
        Samples in a common flow unit within each group.
    group_cols : list of str
        Keys that distinguish locations, scenarios and events. Include duration
        and temporal pattern to keep peaks from separate runs distinct.
    flow_col : str, optional
        Numeric discharge field, typically in m³/s.
    peak_flow_col_name : str, optional
        Label for the maximum in the returned table.

    Returns
    -------
    pandas.DataFrame
        One row per observed group with complete keys. Missing flows are
        skipped and an entirely missing group retains a missing peak.

    Raises
    ------
    ValueError
        Empty grouping list, absent columns or nonnumeric discharge.

    Notes
    -----
    Peaks retain the input unit. Reverse flow can produce a negative maximum.
    No interpolation or absolute-value transformation is applied.
    """
    logger.info("Calculating peak flows grouped by {}", group_cols)

    if not group_cols:
        msg = "At least one grouping column is required"
        raise ValueError(msg)
    missing_cols = [col for col in group_cols if col not in df.columns]
    if missing_cols:
        msg = f"Missing grouping columns in dataframe: {missing_cols}"
        raise ValueError(msg)

    if flow_col not in df.columns:
        msg = f"Missing flow column in dataframe: {flow_col}"
        raise ValueError(msg)
    if not pd.api.types.is_numeric_dtype(df[flow_col]):
        msg = f"Flow column must be numeric: {flow_col}"
        raise ValueError(msg)

    peak_flows: pd.DataFrame = df.groupby(group_cols, sort=False, as_index=False, observed=True)[[flow_col]].max()
    return peak_flows.rename(columns={flow_col: peak_flow_col_name})


def calculate_closure_times(
    df: pd.DataFrame,
    threshold: float,
    group_cols: list[str],
    time_col: str = "Time",
    flow_col: str = "Flow",
    closure_col_name: str = "ClosureTime",
) -> pd.DataFrame:
    """Measure the span from first to last sampled exceedance in each group.

    Parameters
    ----------
    df : pandas.DataFrame
        RORB samples with coincident time and flow in each row.
    threshold : float
        Finite limit in the discharge unit. Equality does not qualify.
    group_cols : list of str
        Keys for one location and event on a common model clock.
    time_col : str, optional
        Numeric elapsed time, typically in hours.
    flow_col : str, optional
        Numeric signed discharge, typically in m³/s.
    closure_col_name : str, optional
        Label for the elapsed span.

    Returns
    -------
    pandas.DataFrame
        One span per observed group, including missing keys, in the input time
        unit. Zero or one usable exceedance gives zero elapsed time.

    Raises
    ------
    ValueError
        Invalid threshold, missing fields, empty grouping list or nonnumeric
        time or discharge.

    Notes
    -----
    The legacy span is the maximum qualifying time minus the minimum.
    Missing flows and times do not establish endpoints. The span includes
    intervening open periods and does not interpolate threshold crossings.
    Use the interval routines in Ryan Hydrology for separate closures.

    Examples
    --------
    >>> data = pd.DataFrame({"site": ["A"] * 3, "Time": [0, 1, 3], "Flow": [8, 0, 9]})
    >>> calculate_closure_times(data, 5, ["site"])["ClosureTime"].tolist()
    [3.0]
    """
    logger.info(
        "Calculating closure times for threshold {}, grouped by {}",
        threshold,
        group_cols,
    )

    if not group_cols:
        msg = "At least one grouping column is required"
        raise ValueError(msg)
    if not math.isfinite(threshold):
        msg = "Closure threshold must be finite"
        raise ValueError(msg)

    # Ensure required columns exist
    missing_cols = [col for col in [*group_cols, time_col, flow_col] if col not in df.columns]
    if missing_cols:
        msg = f"Missing required columns in dataframe: {missing_cols}"
        raise ValueError(msg)
    if not pd.api.types.is_numeric_dtype(df[time_col]):
        msg = f"Time column must be numeric: {time_col}"
        raise ValueError(msg)
    if not pd.api.types.is_numeric_dtype(df[flow_col]):
        msg = f"Flow column must be numeric: {flow_col}"
        raise ValueError(msg)

    records: list[dict[str, object]] = []
    grouper: str | list[str] = group_cols[0] if len(group_cols) == 1 else group_cols
    for group_key, group_df in df.groupby(grouper, sort=False, dropna=False, observed=True):
        if len(group_cols) == 1:
            key_values = (group_key,)
        else:
            if not isinstance(group_key, tuple):
                msg = "Expected a tuple key when grouping by multiple columns"
                raise TypeError(msg)
            key_values = group_key
        exceeded_times = pd.to_numeric(group_df.loc[group_df[flow_col] > threshold, time_col], errors="coerce").dropna()
        closure_time = 0.0 if exceeded_times.empty else float(exceeded_times.max() - exceeded_times.min())
        record: dict[str, object] = dict(zip(group_cols, key_values, strict=True))
        record[closure_col_name] = closure_time
        records.append(record)

    return pd.DataFrame.from_records(records, columns=[*group_cols, closure_col_name])
