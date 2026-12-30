# ryan_library/functions/RORB/read_rorb_files.py
"""Read RORB batch summaries and calculate hydrograph exceedance durations."""

__lazy_modules__ = ["pandas"]

from collections.abc import Iterable
from pathlib import Path

import pandas as pd
from loguru import logger
from pandas import DataFrame

from ..numeric_validation import finite_float
from ._pyrorb import require_result_readers


def find_batch_files(paths: Iterable[Path]) -> list[Path]:
    """Find RORB batch outputs recursively.

    Parameters
    ----------
    paths : iterable of Path
        Roots searched for files matching *batch.out.

    Returns
    -------
    list of Path
        Sorted matches. Overlapping roots can yield repeated paths.
    """
    files: list[Path] = []
    for root in paths:
        files.extend(path for path in root.rglob("*batch.out") if path.is_file())
    return sorted(files)


def parse_batch_output(batchout_file: Path) -> pd.DataFrame:
    """Read validated batch runs and corroborate hydrograph associations.

    Parameters
    ----------
    batchout_file : Path
        Supported RORB batch output with run and parameter tables.

    Returns
    -------
    pandas.DataFrame
        Runs with source paths, CSV association status, available model
        parameters, reader status and diagnostics in table attributes.
        Missing or ambiguous associations must be rejected downstream.
        Absent and inapplicable parameters remain null, never zero.

    Raises
    ------
    ValueError
        Invalid or unsupported table, or multiple distinct values for a
        parameter requiring run-specific interpretation.
    """
    require_result_readers()
    from .associations import associate_batch_csvs
    from .readers import read_rorb_file

    document = read_rorb_file(batchout_file)
    if document.kind != "batch_output" or document.status == "invalid":
        msg = f"Invalid or unsupported RORB batch output: {batchout_file}; {document.diagnostics}"
        raise ValueError(msg)
    runs = document.section("runs")
    # The established workflow processes the full table; only MCP applies the fixed 500-run ceiling.
    associations = associate_batch_csvs(document, max_runs=len(runs.rows))
    result = pd.DataFrame.from_records(runs.rows)
    result["csv"] = [row["path"] for row in associations.rows]
    result["csv_status"] = [row["status"] for row in associations.rows]
    parameters = document.section("parameters")
    for name in ("IL", "CL", "m", "kc", "ROC"):
        values = {row[name] for row in parameters.rows if name in row}
        if len(values) > 1:
            msg = f"Multiple {name} parameter values require scoped interpretation"
            raise ValueError(msg)
        result[name] = next(iter(values)) if values else None
    result["file"] = batchout_file.name
    result["folder"] = str(batchout_file.parent)
    result["Path"] = str(batchout_file.absolute())
    result.attrs["rorb_status"] = document.status
    result.attrs["diagnostics"] = [d.message for d in document.diagnostics]
    return result


def read_hydrograph_csv(filepath: Path) -> pd.DataFrame:
    """Read a validated RORB hydrograph table.

    Parameters
    ----------
    filepath : Path
        RORB hydrograph CSV containing a common model clock and location series.

    Returns
    -------
    pandas.DataFrame
        Time in hours and hydrograph values in source units. Use
        ``read_rorb_file`` to retain line numbers, Inc, provenance and diagnostics.

    Raises
    ------
    ValueError
        Invalid or unsupported input. No partial table is returned.
    """
    from .readers import read_rorb_file

    document = read_rorb_file(filepath)
    if document.kind != "hydrograph_csv" or document.status == "invalid":
        msg = f"Invalid or unsupported RORB hydrograph: {filepath}; {document.diagnostics}"
        raise ValueError(msg)
    table = document.section("hydrographs")
    return pd.DataFrame.from_records(table.rows).drop(columns=["line", "Inc"])


def _location_name(column: str) -> str:
    """Return a concise, non-empty location label from a RORB header."""
    prefix = "Calculated hydrograph:"
    label = column.strip()
    if label.startswith(prefix):
        label = label.removeprefix(prefix).strip()
        return label or "Calculated hydrograph"
    return label


def validate_flow_thresholds(thresholds: Iterable[float]) -> list[float]:
    """Materialise the requested flow limits in input order.

    Parameters
    ----------
    thresholds : iterable of float
        Finite values in the same units as the source discharge.

    Returns
    -------
    list of float
        Validated limits, retaining duplicates and zero.

    Raises
    ------
    ValueError
        Empty input or invalid limit.

    Examples
    --------
    >>> validate_flow_thresholds([5, 0, 5])
    [5.0, 0.0, 5.0]
    """
    values = [finite_float(value, "Flow threshold") for value in thresholds]
    if not values:
        msg = "At least one threshold is required"
        raise ValueError(msg)
    return values


def analyze_hydrograph(
    aep: str,
    duration: str,
    tp: int,
    csv_path: Path,
    out_path: Path,
    thresholds: list[float],
) -> pd.DataFrame:
    """Count sampled exceedance hours for one RORB event.

    Parameters
    ----------
    aep : str
        Source annual exceedance probability label.
    duration : str
        Storm duration label retained as supplied.
    tp : int
        Temporal pattern identifier for this run.
    csv_path : Path
        Associated hydrograph with uniformly spaced model hours.
    out_path : Path
        Batch output path recorded as provenance.
    thresholds : list of float
        Finite flow limits in the source discharge unit, normally m³/s.

    Returns
    -------
    pandas.DataFrame
        One row per usable location and threshold including zero hours for
        no exceedance, preserving the temporal pattern population. A column
        containing nonnumeric flow is skipped after logging. An empty table,
        missing time field or lack of flow columns yields an empty result
        if the reader has accepted the file.

    Raises
    ------
    ValueError
        Invalid thresholds, malformed hydrograph or detected insufficient,
        nonpositive or nonuniform time steps.

    Notes
    -----
    Duration_Exceeding equals the number of samples strictly above the
    limit times the first time step in hours. Step differences up to 1e-9
    hours are tolerated. Each qualifying sample, including the last, counts
    for a full step. Two separate high samples at half-hour spacing of the
    model clock contribute one hour regardless of intervening low samples.
    No crossing interpolation or first-to-last span calculation is applied.
    """
    thresholds = validate_flow_thresholds(thresholds)
    hydrograph: DataFrame = read_hydrograph_csv(filepath=csv_path)
    if hydrograph.empty:
        return pd.DataFrame()
    if "Time (hrs)" not in hydrograph.columns:
        logger.error("Missing 'Time (hrs)' in {}", csv_path)
        return pd.DataFrame()

    time_values = pd.to_numeric(hydrograph["Time (hrs)"], errors="coerce")
    time_steps = time_values.diff().dropna()
    if len(time_values.index) < 2 or time_steps.empty or time_steps.isna().any() or (time_steps <= 0).any():
        msg = f"RORB hydrograph has insufficient or invalid time steps: {csv_path}"
        raise ValueError(msg)
    timestep = float(time_steps.iloc[0])
    if not (time_steps - timestep).abs().le(1e-9).all():
        msg = f"RORB hydrograph has non-uniform time steps: {csv_path}"
        raise ValueError(msg)

    hydrograph_columns = [column for column in hydrograph.columns if column != "Time (hrs)"]
    if not hydrograph_columns:
        logger.error("No hydrograph columns found in {}", csv_path)
        return pd.DataFrame()

    records: list[dict[str, float | str | int]] = []
    for column in hydrograph_columns:
        flows = pd.to_numeric(hydrograph[column], errors="coerce")
        if flows.notna().sum() != len(flows.index):
            logger.error("Non-numeric hydrograph values in column {!r} of {}", column, csv_path)
            continue
        location = _location_name(column)
        for threshold in thresholds:
            exceedance_duration = float((flows > threshold).sum()) * timestep
            records.append(
                {
                    "AEP": aep,
                    "Duration": duration,
                    "TP": tp,
                    "Location": location,
                    "ThresholdFlow": float(threshold),
                    "Duration_Exceeding": exceedance_duration,
                    "out_path": str(out_path),
                }
            )
    return pd.DataFrame.from_records(records)
