# ryan_library/functions/tuflow/closure_durations_functions.py

# ryan_library\functions\tuflow\closure_durations_functions.py
"""Shared closure-duration helpers used by the TUFLOW orchestrator.

These helpers operate on processed PO DataFrames produced by the TUFLOW
processors. They are intentionally logic-only (no I/O) so they can be reused and
unit-tested independently of the orchestration layer.
"""

__lazy_modules__ = ["pandas"]

from itertools import pairwise
from math import isfinite, ulp
from typing import cast

import pandas as pd
from loguru import logger
from pandas import DataFrame

from ...processors.tuflow.processor_collection import ProcessorCollection
from .. import ensemble_settings as params
from ..hydrology.closure_intervals import validate_time_axis
from ..pandas.median_calc import closure_policy, summarise_closure_group


def first_value(series: pd.Series) -> str:
    """Return the first nonempty value as stripped text.

    Parameters
    ----------
    series : pandas.Series
        Values in source order. Missing values and whitespace are ignored.

    Returns
    -------
    str
        First usable label, or an empty string if none is available.
    """
    for value in series:
        if pd.notna(value):
            text: str = str(value).strip()
            if text:
                return text
    return ""


def timestep_from_series(time_values: pd.Series) -> float | None:
    """Return the first printed interval for a uniform, increasing PO clock.

    Parameters
    ----------
    time_values : pandas.Series
        Model times in hours, in the original sample order.

    Returns
    -------
    float or None
        First interval in hours. Fewer than two samples, invalid times,
        the -99999 sentinel, reversals, duplicate times or irregular spacing
        give None.

    Notes
    -----
    Minute clocks printed to six decimal places can alternate between
    0.016666 and 0.016667 hours. The check limits both the spread of gaps
    and departures from the straight line between the endpoints.

    Examples
    --------
    >>> import pandas as pd
    >>> from ryan_library.functions.tuflow.closure_durations_functions import timestep_from_series
    >>> timestep_from_series(pd.Series([0., 0.016667, 0.033333]))
    0.016667
    >>> timestep_from_series(pd.Series([0., 1., 3.])) is None
    True
    """
    times: list[float] = (
        pd.to_numeric(time_values, errors="coerce").to_numpy(dtype="float64", na_value=float("nan")).tolist()
    )
    if len(times) < 2 or -99999.0 in times:
        return None
    try:
        validate_time_axis(times, max_gap_hours=None)
    except ValueError:
        return None
    step = times[1] - times[0]
    mean_step = (times[-1] - times[0]) / (len(times) - 1)
    # Bound float subtraction error at the clock scale. Never admit an
    # omitted interval even on clocks finer than the native print precision.
    tolerance = min(1e-6 + 4 * max(ulp(times[0]), ulp(times[-1])), mean_step / 2)
    smallest = largest = step
    for index, (left, right) in enumerate(pairwise(times), start=1):
        gap = right - left
        smallest = min(smallest, gap)
        largest = max(largest, gap)
        if largest - smallest > tolerance or abs((right - times[0]) - index * mean_step) > tolerance:
            return None
    return step


def validate_sampled_thresholds(thresholds: list[float]) -> None:
    """Check that every sampled comparison level is finite.

    Parameters
    ----------
    thresholds : list of float
        Levels in the same units as the selected measurement.

    Raises
    ------
    ValueError
        If a level is infinite or NaN.
    """
    if not all(isfinite(threshold) for threshold in thresholds):
        message = "Sampled closure thresholds must be finite numbers"
        raise ValueError(message)


def collect_po_data(collection: ProcessorCollection) -> DataFrame:
    """Combine the PO tables in processor order.

    Parameters
    ----------
    collection : ProcessorCollection
        Processors to inspect for the PO data type.

    Returns
    -------
    pandas.DataFrame
        Concatenated observations with a fresh index, or an empty table
        when the collection contains no PO processors.
    """
    frames: list[DataFrame] = [processor.df for processor in collection.processors if processor.data_type == "PO"]
    return pd.concat(frames, ignore_index=True) if frames else DataFrame()


def calculate_threshold_durations(
    po_df: DataFrame,
    thresholds: list[float],
    measurement_type: str,
) -> DataFrame:
    """Count sampled exceedances for each observed event and threshold.

    Parameters
    ----------
    po_df : pandas.DataFrame
        Observations with Type, Location, Time in hours and Value. Keep samples
        in time order within each location and available path, run, AEP,
        storm duration and temporal pattern group.
    thresholds : list of float
        Finite comparison levels in the units of Value.
    measurement_type : str
        Case-insensitive Type label selecting the measurement to compare.

    Returns
    -------
    pandas.DataFrame
        One row per event and threshold. Duration_Exceeding is the number
        of samples strictly above the level times the first interval in hours.
        An unusable clock or invalid sample, including -99999, gives NaN and
        UNUSABLE. A valid event with no exceedances gives zero hours.

    Raises
    ------
    ValueError
        If a threshold is nonfinite.

    Examples
    --------
    With half-hour samples the value equal to the threshold contributes no time.

    >>> import pandas as pd
    >>> from ryan_library.functions.tuflow.closure_durations_functions import calculate_threshold_durations
    >>> samples = pd.DataFrame({"Type": "Flow", "Location": "A", "Time": [0., 0.5, 1.], "Value": [1., 2., 3.]})
    >>> calculate_threshold_durations(samples, [2., 3.], "flow")["Duration_Exceeding"].tolist()
    [0.5, 0.0]
    """
    validate_sampled_thresholds(thresholds)
    if po_df.empty:
        return DataFrame()

    filtered: DataFrame = po_df.copy()
    filtered["Type"] = filtered["Type"].astype(str).str.strip()
    filtered = filtered[filtered["Type"].str.lower() == measurement_type.lower()]
    if filtered.empty:
        logger.warning("No PO rows found for measurement type '{}'. Skipping.", measurement_type)
        return DataFrame()

    group_keys: list[str] = [
        "directory_path",
        "trim_runcode",
        "Location",
        "aep_text",
        "duration_text",
        "tp_text",
    ]
    available_keys: list[str] = [key for key in group_keys if key in filtered.columns]
    if "Location" not in available_keys:
        logger.warning("PO data is missing a 'Location' column. Skipping duration calculation.")
        return DataFrame()

    filtered["Time"] = pd.to_numeric(filtered["Time"], errors="coerce")
    filtered["Value"] = pd.to_numeric(filtered["Value"], errors="coerce")
    filtered = filtered.dropna(subset=["Location"])

    records: list[dict[str, object]] = []
    for _, group in filtered.groupby(available_keys, dropna=False, observed=False):
        timestep = timestep_from_series(time_values=group["Time"])
        # -99999 is TUFLOW's documented no-data marker; negative flows and
        # ordinary zeroes remain legitimate hydraulic observations.
        valid_value = group["Value"].notna() & group["Value"].abs().ne(float("inf")) & group["Value"].ne(-99999.0)
        valid_event = timestep is not None and bool(valid_value.all())
        if not valid_event:
            logger.warning(
                "Unusable PO event at location '{}': missing/nonfinite sample, no-data marker or invalid/irregular clock; "
                "closure will not be reported as zero.",
                first_value(group["Location"]),
            )

        out_path: str = first_value(series=group["directory_path"]) if "directory_path" in group.columns else ""
        trim_runcode: str = first_value(series=group["trim_runcode"]) if "trim_runcode" in group.columns else ""
        aep: str = first_value(series=group["aep_text"]) if "aep_text" in group.columns else ""
        duration: str = first_value(series=group["duration_text"]) if "duration_text" in group.columns else ""
        tp: str = first_value(series=group["tp_text"]) if "tp_text" in group.columns else ""
        location: str = first_value(series=group["Location"])

        for threshold in thresholds:
            closure_hours = (
                float((group["Value"] > threshold).sum()) * timestep
                if valid_event and timestep is not None
                else float("nan")
            )
            records.append(
                {
                    "AEP": aep,
                    "Duration": duration,
                    "TP": tp,
                    "Location": location,
                    "ThresholdFlow": float(threshold),
                    "Duration_Exceeding": closure_hours,
                    "out_path": out_path,
                    "trim_runcode": trim_runcode,
                    "Event_Status": "OK" if valid_event else "UNUSABLE",
                }
            )

    return DataFrame(data=records)


def summarise_results(
    df: DataFrame,
    *,
    median_rank: params.MedianRank | None = None,
    statistic: params.Statistic | None = None,
    representative: params.Representative | None = None,
    critical_ranking: params.CriticalRanking | None = None,
) -> DataFrame:
    """Select the governing duration and summarise each closure population.

    Parameters
    ----------
    df : pandas.DataFrame
        Event rows from calculate_threshold_durations, with exceedance times in hours.
    median_rank : MedianRank, optional
        Legacy lower or upper middle choice for the default statistic and
        representative. The default uses the upper middle.
    statistic : Statistic, optional
        Override the quantity calculated across patterns within each duration.
    representative : Representative, optional
        Override the rule for selecting an observed pattern.
    critical_ranking : CriticalRanking, optional
        Choose whether the statistic or representative governs duration selection.
        The default ranks by statistic.

    Returns
    -------
    pandas.DataFrame
        One row per path, run, location, threshold and AEP. Closure values are
        in hours. Critical_Duration identifies the storm duration. Counts retain
        unusable observations and distinguish partial from unusable populations.

    Raises
    ------
    ValueError
        If the settings are invalid or ranking requires a disabled representative.

    See Also
    --------
    calculate_threshold_durations : Build the event rows from sampled PO data.
    """
    policy = closure_policy(
        median_rank, statistic=statistic, representative=representative, critical_ranking=critical_ranking
    )
    final_columns: list[str] = [
        "Path",
        "trim_runcode",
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
        "count_TP_aep",
        "count_unusable_TP_aep",
        "count_duration",
        "count_duration_unusable",
        "tp_population_status",
        "Statistic",
        "Representative",
        "Critical_Ranking",
        "Critical_Ranking_Value",
    ]
    if df.empty:
        return DataFrame(columns=final_columns)

    observations = df.copy()
    if "trim_runcode" not in observations.columns:
        observations["trim_runcode"] = ""

    grouped = observations.groupby(["out_path", "trim_runcode", "Location", "ThresholdFlow", "AEP"], dropna=False)
    records: list[dict[str, object]] = []
    for name, group in grouped:
        path, run_code, location, threshold, aep = cast("tuple[str, str, str, float, str]", name)
        # Existing TP/source tie-breaking is deterministic
        # when tp_text is present; raw closure observations use the TP column.
        group_for_stats = group.assign(tp_text=group["TP"].astype("string"))
        stats = summarise_closure_group(group_for_stats, policy=policy)
        count_valid = stats.contributing
        count_unusable = stats.unusable
        population_status = "UNUSABLE" if count_valid == 0 else ("PARTIAL" if count_unusable else "OK")
        row: list[object] = [path, run_code, location, threshold, aep]
        row.extend(
            [
                stats.central_value,
                stats.duration,
                stats.representative_tp,
                stats.low,
                stats.high,
                stats.average,
                stats.representative_tp,
                stats.representative_value,
                count_valid,
                count_unusable,
                stats.durations,
                stats.unusable_durations,
                population_status,
                policy.statistic.value,
                policy.representative.value,
                policy.critical_ranking.value,
                stats.ranking_value,
            ]
        )
        records.append(dict(zip(final_columns, row, strict=True)))
    return DataFrame.from_records(data=records, columns=final_columns)
