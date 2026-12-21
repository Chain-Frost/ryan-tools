"""Coordinate RORB ensemble analysis and plotting."""

# moved from unsorted, not tested in production yet - 2026-08-20

from math import isfinite
from pathlib import Path

import numpy as np
import pandas as pd
from loguru import logger

from ryan_library.functions.path_stuff import sanitize_windows_filename
from ryan_library.functions.RORB.ensemble_analysis import (
    calculate_closure_times,
    calculate_peak_flows,
    read_rorb_parquet,
)
from ryan_library.functions.RORB.ensemble_plotting import plot_exceedance_duration, plot_peak_flow_distribution


def _read_ensemble(
    input_path: Path, locations: list[str] | None, capacity_threshold: float | None
) -> tuple[pd.DataFrame, list[str]]:
    """Validate the selected population before publishing either distribution."""
    if capacity_threshold is not None and not isfinite(capacity_threshold):
        msg = "Closure threshold must be finite"
        raise ValueError(msg)
    df = read_rorb_parquet(input_path)
    if not df.columns.is_unique:
        msg = "RORB ensemble columns must be unique"
        raise ValueError(msg)
    required_columns = {"Flow", "Location", "AEP", "Duration"}
    if capacity_threshold is not None:
        required_columns.add("Time")
    missing = sorted(required_columns - set(df.columns))
    if missing:
        msg = f"RORB data is missing required columns: {missing}"
        raise ValueError(msg)

    # Filter by locations if specified
    if locations:
        df = df.loc[df["Location"].isin(locations)].copy()
    if df.empty:
        msg = "No ensemble rows remain after applying location filters"
        raise ValueError(msg)

    return df, _validated_grouping(df, capacity_threshold)


def _validated_grouping(df: pd.DataFrame, capacity_threshold: float | None) -> list[str]:
    group_cols = ["Model", "Location", "Method", "CC", "AEP", "Duration", "TP", "RunID"]

    # Ensure only existing grouping columns are used
    group_cols = [col for col in group_cols if col in df.columns]

    if df[group_cols].isna().any().any() or ("RunID" in df and df["RunID"].astype("string").str.strip().eq("").any()):
        msg = "Missing RORB ensemble identity. Supply complete grouping fields, including RunID when present."
        raise ValueError(msg)
    if "Time" in df and df.duplicated([*group_cols, "Time"]).any():
        msg = "Repeated RORB time within an event. Provide distinct RunID values for independent runs."
        raise ValueError(msg)
    for column in ("Flow", "Time") if capacity_threshold is not None else ("Flow",):
        if (
            not pd.api.types.is_numeric_dtype(df[column])
            or not np.isfinite(df[column].to_numpy(dtype=float, na_value=np.nan)).all()
        ):
            msg = f"Expected finite numeric RORB {column} samples"
            raise ValueError(msg)

    return group_cols


def orchestrate_ensemble_plotting(
    input_path: Path,
    output_dir: Path,
    locations: list[str] | None = None,
    capacity_threshold: float | None = None,
    source: str = "rorb",
) -> None:
    """Coordinates reading ensemble model results and plotting peak flows and closure times."""
    logger.info("Starting ensemble plotting orchestration for source: {}", source)

    if source.lower() == "rorb":
        df, group_cols = _read_ensemble(input_path, locations, capacity_threshold)

        # 1. Plot Peak Flows
        logger.info("Processing Peak Flows")
        peak_df = calculate_peak_flows(df, group_cols=group_cols, flow_col="Flow", peak_flow_col_name="PeakFlow")

        for loc in peak_df["Location"].drop_duplicates().tolist():
            loc_df: pd.DataFrame = peak_df.loc[peak_df["Location"].eq(loc)].copy()
            safe_location = sanitize_windows_filename(str(loc))
            out_plot = output_dir / f"PeakFlow_{safe_location}.png"

            # Aggregate over TPs (temporal patterns). The box plot uses 'Duration' as hue and 'AEP' as x
            # and takes the distribution over the other variables (like TP, Method, CC).
            plot_peak_flow_distribution(
                df=loc_df,
                output_path=out_plot,
                location=str(loc),
                aep_col="AEP",
                peak_flow_col="PeakFlow",
                duration_col="Duration",
            )

        # 2. Plot Closure Times if capacity threshold is provided
        if capacity_threshold is not None:
            logger.info("Processing closure times with threshold {}", capacity_threshold)
            closure_df = calculate_closure_times(
                df,
                threshold=capacity_threshold,
                group_cols=group_cols,
                time_col="Time",
                flow_col="Flow",
                closure_col_name="ClosureTime",
            )

            for loc in closure_df["Location"].drop_duplicates().tolist():
                loc_df: pd.DataFrame = closure_df.loc[closure_df["Location"].eq(loc)].copy()
                safe_location = sanitize_windows_filename(str(loc))
                out_plot = output_dir / f"ClosureTime_{safe_location}.png"

                # Plot closure time distribution over AEP, with CC as hue
                hue_col = "CC" if "CC" in closure_df.columns else "Duration"

                plot_exceedance_duration(
                    df=loc_df,
                    output_path=out_plot,
                    location=str(loc),
                    aep_col="AEP",
                    duration_col="ClosureTime",
                    hue_col=hue_col,
                )
    else:
        msg = f"Data source '{source}' is not supported yet."
        raise NotImplementedError(msg)

    logger.info("Ensemble plotting orchestration complete.")
