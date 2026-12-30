"""Extract per-duration peak statistics and optional representative events from RORB .out files.

Run this repository-only script in its own folder to scan *.out files
recursively beneath that folder. It writes processed_output.csv beside
the script. Install pyrorb to validate RORBWin batch summaries. Unbannered
table extracts and pandas-only installations retain legacy parsing. Check
results against representative RORB output before engineering use.

Importing the module does not change the working directory, read files or
write reports. Only calling main() or running this file starts processing.
"""

from __future__ import annotations

import argparse
import re
import sys
from codecs import BOM_UTF8
from dataclasses import dataclass
from enum import StrEnum
from functools import reduce
from importlib.util import find_spec
from math import isfinite
from pathlib import Path
from statistics import fmean, median, median_high, median_low
from typing import Literal

import pandas as pd


class MIDDLE(StrEnum):
    """Local choices keep copied scripts usable with pandas alone."""

    LOWER_MIDDLE = "lower_middle"
    UPPER_MIDDLE = "upper_middle"


class STAT(StrEnum):
    """Statistic across finite event peaks."""

    MEAN = "mean"
    MEDIAN = "median"
    MEDIAN_LOWER = "median_lower"
    MEDIAN_UPPER = "median_upper"


class REP(StrEnum):
    """Rule for adopting an observed temporal pattern."""

    NONE = "none"
    NEAREST_LOWER = "nearest_lower"
    NEAREST_UPPER = "nearest_upper"
    AT_OR_BELOW = "at_or_below"
    AT_OR_ABOVE = "at_or_above"
    LOWER_MIDDLE = "lower_middle"
    UPPER_MIDDLE = "upper_middle"


class RANK(StrEnum):
    """Quantity used to rank durations."""

    STATISTIC = "statistic"
    REPRESENTATIVE = "representative"


# None keeps the legacy preset. Set e.g. STAT.MEAN or "mean", REP.AT_OR_ABOVE or
# "at_or_above", RANK.STATISTIC or "statistic". Use "none" for no selected run.
# Explicit options add calculated, observed, TPat and critical-duration fields per site.
# Calculate one peak across the TPs for each duration (e.g. "median" averages the middle pair).
STATISTIC: STAT | str | None = None
# Choose an actual run for its peak and associated results. "none" leaves event fields blank.
REPRESENTATIVE: REP | str | None = None
# Pick the duration with the largest calculated peak ("statistic") or adopted peak ("representative").
CRITICAL_RANKING: RANK | str | None = None

# Choose a real run so the peak and TPat stay together. For ten ascending peaks
# use MIDDLE.LOWER_MIDDLE (fifth) or MIDDLE.UPPER_MIDDLE (sixth, original default).
# Equivalent text settings are "lower_middle" and "upper_middle".
MEDIAN_RANK: MIDDLE | Literal["lower_middle", "upper_middle"] = MIDDLE.UPPER_MIDDLE


_PeakTable = tuple[dict[str, float], list[str], list[list[str]]]
_RUN_HEADER = "Run        Duration             AEP"


def _inline_losses(line: str, parameters: dict[str, float]) -> None:
    """Preserve legacy CSV columns by omitting the separate native loss table."""
    values = re.findall(r"[-+]?\d*\.\d+|\d+", line)
    if len(values) >= 2:
        parameters["Initial_loss_mm"] = float(values[0])
        parameters["Cont_loss_mm_per_h"] = float(values[1])


def _batch_table(content: bytes, path: Path) -> _PeakTable | None:
    """Use the validated native table without normalising printed group labels."""
    if find_spec("pyrorb") is None and find_spec("runoff_routing") is None:
        print(f"Warning: {path}: install pyrorb for validation. Using unvalidated legacy parsing.", file=sys.stderr)
        return _legacy_table(content.decode("latin1").splitlines())

    try:
        from pyrorb.rorb_readers.readers import MAX_FILE_BYTES, read_rorb_bytes
    except ImportError as exc:
        message = "Upgrade PyRORB for RORB batch reading: python -m pip install --upgrade pyrorb"
        raise ImportError(message) from exc

    if len(content) > MAX_FILE_BYTES:
        print(f"Skipping {path}: exceeds PyRORB's {MAX_FILE_BYTES}-byte reader limit.", file=sys.stderr)
        return None
    document = read_rorb_bytes(content, path=path, encoding="latin1")
    if document.status == "invalid":
        error = next(item for item in document.diagnostics if item.severity == "error")
        print(f"Skipping {path}: {error.code} - {error.message}", file=sys.stderr)
        return None
    if document.kind != "batch_output":
        print(f"Skipping {path}: unrecognised batch summary.", file=sys.stderr)
        return None

    parameters: dict[str, float] = {}
    for record in document.section("parameters").rows:
        kc, m = record.get("kc"), record.get("m")
        if isinstance(kc, float) and isinstance(m, float):
            parameters.update(kc=kc, m=m)
    for line in document.lines:
        if "Initial loss (mm)" in line:
            _inline_losses(line, parameters)

    # Keep printed duration units, percentage/EY labels and zero-padded
    # patterns. Pandas needs E in place of the validated Fortran D exponent.
    tokens = document.section("runs").source_tokens
    headers = [name for name in tokens[0] if name != "Unit"]
    rows = [
        [
            raw["Run"],
            f"{raw['Duration']} {raw['Unit']}",
            raw["AEP"],
            raw["TPat"],
            *(raw[c].replace("D", "E").replace("d", "e") for c in headers[4:]),
        ]
        for raw in tokens
    ]
    return parameters, headers, rows


def _legacy_table(lines: list[str]) -> _PeakTable:
    """Retain the original RORB marker and double-space parsing rules."""
    parameters: dict[str, float] = {}
    data_rows: list[list[str]] = []
    headers: list[str] = []
    header_index: int | None = None

    for i, line in enumerate(lines):
        if "Parameters:  kc =" in line:
            values = re.findall(r"[-+]?\d*\.\d+|\d+", line)
            if len(values) >= 2:
                parameters["kc"] = float(values[0])
                parameters["m"] = float(values[1])
        elif "Initial loss (mm)" in line:
            _inline_losses(line, parameters)

        if _RUN_HEADER in line:
            header_index = i
            headers = re.split(r"\s{2,}", line.strip())

        if header_index is not None and i > header_index:
            values = re.split(r"\s{2,}", line.strip())
            if len(values) == len(headers):
                data_rows.append(values)

    return parameters, headers, data_rows


def _get_median_tpat(group: pd.DataFrame, peak_col: str, median_rank: MIDDLE) -> pd.Series:
    """Select the observed peak and TPat at the same rank."""
    sorted_group = group.sort_values(by=peak_col, ascending=True).reset_index(drop=True)
    n = len(sorted_group)
    if n == 0:
        return pd.Series({"Median_Peak": None, "Median_TPat": None})
    median_index = n // 2 if median_rank == MIDDLE.UPPER_MIDDLE else (n - 1) // 2
    try:
        median_peak = sorted_group.iloc[median_index][peak_col]
        median_tpat = sorted_group.iloc[median_index]["TPat"]
    except IndexError:
        median_peak = None
        median_tpat = None
    return pd.Series(data={"Median_Peak": median_peak, "Median_TPat": median_tpat})


def _build_median_frame(df: pd.DataFrame, peak_columns: list[str], median_rank: MIDDLE) -> pd.DataFrame:
    """Merge peak-column medians on Duration/AEP, as in the legacy script."""
    median_data: list[pd.DataFrame] = []
    for peak_col in peak_columns:
        median_df = (
            df.groupby(["Duration", "AEP"])[[peak_col, "TPat"]]
            .apply(_get_median_tpat, peak_col=peak_col, median_rank=median_rank)
            .reset_index()
        )
        median_data.append(
            median_df.rename(columns={"Median_Peak": f"Median_{peak_col}", "Median_TPat": f"Median_TPat_{peak_col}"})
        )
    if len(median_data) == 1:
        return median_data[0]
    return reduce(lambda left, right: left.merge(right, on=["Duration", "AEP"], how="outer"), median_data)


@dataclass(frozen=True)
class Selection:
    """Keep the standalone script usable without Ryan Tools or PyRORB."""

    statistic: STAT
    representative: REP
    ranking: RANK

    def __post_init__(self) -> None:
        """Reject representative ranking without an adopted event."""
        if self.ranking == RANK.REPRESENTATIVE and self.representative == REP.NONE:
            msg = "Ranking by representative requires an event. Use --critical-ranking statistic."
            raise ValueError(msg)

    def summarise(self, values: list[float]) -> tuple[float, int | None]:
        """Use ascending, finite peaks. Keep source order among exact ties."""
        measure = {STAT.MEAN: fmean, STAT.MEDIAN: median, STAT.MEDIAN_LOWER: median_low, STAT.MEDIAN_UPPER: median_high}
        value = min(values[-1], max(values[0], float(measure[self.statistic](values))))
        rule = self.representative
        if rule == REP.NONE:
            return value, None
        if rule == REP.LOWER_MIDDLE:
            return value, (len(values) - 1) // 2
        if rule == REP.UPPER_MIDDLE:
            return value, len(values) // 2
        if rule == REP.AT_OR_ABOVE:
            peak = min(x for x in values if x >= value)
        elif rule == REP.AT_OR_BELOW:
            peak = max(x for x in values if x <= value)
        elif self.statistic == STAT.MEDIAN:
            peak = median_low(values) if rule == REP.NEAREST_LOWER else median_high(values)
        else:
            peak = min(values, key=lambda x: (abs(x - value), -x if rule == REP.NEAREST_UPPER else x))
        return value, values.index(peak)


def _selection_frame(df: pd.DataFrame, peaks: list[str], selection: Selection) -> pd.DataFrame:
    """Rank each site's durations within one file and printed frequency. Retain all tied maxima."""
    records: list[dict[str, object]] = []
    for _, group in df.groupby(["Duration", "AEP"]):
        row: dict[str, object] = {
            "Duration": group["Duration"].iloc[0],
            "AEP": group["AEP"].iloc[0],
            "Statistic": selection.statistic.value,
            "Representative": selection.representative.value,
            "Critical_Ranking": selection.ranking.value,
        }
        for peak in peaks:
            ordered = group.loc[group[peak].map(isfinite)].sort_values(peak, kind="stable")
            row[f"Count_{peak}"] = len(ordered)
            row[f"Excluded_{peak}"] = len(group) - len(ordered)
            value, index = selection.summarise(ordered[peak].tolist()) if len(ordered) else (None, None)
            adopted = ordered[peak].iloc[index] if index is not None else None
            row[f"Calculated_{peak}"] = value
            row[f"Adopted_{peak}"] = adopted
            row[f"TPat_{peak}"] = ordered["TPat"].iloc[index] if index is not None else None
            row[f"Ranking_{peak}"] = value if selection.ranking == RANK.STATISTIC else adopted
        records.append(row)
    result = pd.DataFrame(records)
    for peak in peaks:
        metric = result[f"Ranking_{peak}"]
        result[f"Critical_{peak}"] = metric.notna() & metric.eq(metric.groupby(result["AEP"]).transform("max"))
    return result


def _process_out_file(
    file_path: Path, script_dir: Path, median_rank: MIDDLE = MIDDLE.UPPER_MIDDLE, selection: Selection | None = None
) -> pd.DataFrame | None:
    """Return one parsed RORB summary or None for a skipped file."""
    try:
        content = file_path.read_bytes().removeprefix(BOM_UTF8)
    except OSError:
        # Preserve the legacy behaviour: unreadable files are skipped individually.
        return None

    stripped = content.lstrip()
    table = (
        _batch_table(stripped, file_path)
        if stripped.startswith(b"RORBWin Batch Run Summary")
        else _legacy_table(content.decode("latin1").splitlines())
    )
    if table is None:
        return None
    parameters, headers, data_rows = table
    if not data_rows:
        return None

    df = pd.DataFrame(data=data_rows, columns=headers)
    non_numeric_columns = ["Run", "Duration", "AEP", "TPat"]
    for col in df.columns:
        if col not in non_numeric_columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    peak_columns = [col for col in df.columns if col.startswith("Peak")]
    if not peak_columns:
        return None

    final_median_df = (
        _build_median_frame(df, peak_columns, median_rank)
        if selection is None
        else _selection_frame(df, peak_columns, selection)
    )
    result_columns = [key for key in final_median_df.columns if key not in ("Duration", "AEP")]
    for key, value in parameters.items():
        final_median_df[key] = value

    final_median_df["Filename"] = file_path.name
    run_parts = file_path.stem.replace(" ", "_").split("_")
    for num, part in enumerate(run_parts):
        final_median_df[f"r{num}"] = str(part)

    try:
        relative_path = file_path.parent.relative_to(script_dir).as_posix()
    except ValueError:
        relative_path = "."
    final_median_df["Relative_Path"] = relative_path

    parameter_columns = list(parameters.keys())
    r_columns = [col for col in final_median_df.columns if col.startswith("r")]
    final_columns_order = [
        "Filename",
        "Relative_Path",
        "Duration",
        "AEP",
        *result_columns,
        *parameter_columns,
        *r_columns,
    ]
    return final_median_df[final_columns_order]


def main(
    median_rank: str = MEDIAN_RANK,
    *,
    statistic: str | None = STATISTIC,
    representative: str | None = REPRESENTATIVE,
    critical_ranking: str | None = CRITICAL_RANKING,
) -> None:
    """Write processed_output.csv beside the script from recursively found .out files.

    Parameters
    ----------
    median_rank : str, optional
        Lower or upper observed middle peak in the legacy report.
    statistic : str, optional
        Mean, midpoint median or observed middle rank by site and duration.
    representative : str, optional
        Adopt an actual event using this rule or select "none" to omit it.
    critical_ranking : str, optional
        Rank durations by statistic or representative peak.

    Raises
    ------
    FileNotFoundError
        No .out file exists under the script directory.
    ValueError
        Selection settings are incompatible or no file yields usable data.

    Notes
    -----
    The caller's working directory is unchanged. Peaks retain source units.
    Legacy ranks include zeroes and missing peaks sorted last. Explicit
    policies use finite values and retain tied critical durations per site,
    file and printed frequency. Existing combined output is overwritten.
    """
    rank = MIDDLE(median_rank.strip().lower())
    selection = None
    if statistic is not None or representative is not None or critical_ranking is not None:
        preset = STAT.MEDIAN_LOWER if rank == MIDDLE.LOWER_MIDDLE else STAT.MEDIAN_UPPER
        selection = Selection(
            preset if statistic is None else STAT(statistic.strip().lower()),
            REP(rank.value) if representative is None else REP(representative.strip().lower()),
            RANK.STATISTIC if critical_ranking is None else RANK(critical_ranking.strip().lower()),
        )
    script_dir = Path(__file__).absolute().parent
    out_files = list(script_dir.rglob("*.out"))
    if not out_files:
        msg = "No .out files found in the directory and its subdirectories."
        raise FileNotFoundError(msg)

    all_median_data: list[pd.DataFrame] = []
    processed_count = 0
    skipped_count = 0
    for file_path in out_files:
        result = _process_out_file(file_path, script_dir, rank, selection)
        if result is None:
            skipped_count += 1
            continue
        all_median_data.append(result)
        processed_count += 1
        print(f"Processed file: {file_path}")

    if not all_median_data:
        msg = "No valid data was processed from the .out files."
        raise ValueError(msg)

    combined_median_df = pd.concat(all_median_data, ignore_index=True)
    output_path = "processed_output.csv"
    combined_median_df.to_csv(script_dir / output_path, index=False)

    print("\nProcessing Summary:")
    print(f"Total files processed: {processed_count}")
    print(f"Total files skipped: {skipped_count}")
    if selection is not None:
        print(f"{selection}. Finite peaks only. All tied critical durations are flagged per site, file and AEP or EY.")
        print(f"Results have been saved to '{output_path}'.")
        return
    middle, ordinal = ("upper", "sixth") if rank == MIDDLE.UPPER_MIDDLE else ("lower", "fifth")
    print(
        f"Each Median_Peak and its Median_TPat come from the {middle}-middle run after sorting that peak "
        "in ascending order within each file, duration and AEP or EY group. "
        f"For ten runs this is the {ordinal} value. Zeroes count and ties follow pandas sort order. "
        "Missing peaks in legacy tables sort last and still count towards the rank."
    )
    print(f"Results have been saved to '{output_path}'.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--median-rank",
        type=str.lower,
        choices=list(MIDDLE),
        default=MEDIAN_RANK,
        help=f"Choose the fifth (lower_middle) or sixth (upper_middle) of ten ascending peaks. Odd groups use the same middle run. Default {MEDIAN_RANK}.",
    )
    parser.add_argument(
        "--statistic",
        choices=list(STAT),
        type=str.lower,
        default=STATISTIC,
        help="Calculate a mean, midpoint median, or lower/upper middle peak for each duration.",
    )
    parser.add_argument(
        "--representative",
        choices=list(REP),
        type=str.lower,
        default=REPRESENTATIVE,
        help="Nearest breaks equal distances down/up. At or below/above stays on that side. Middle selects a rank. none leaves TPat blank.",
    )
    parser.add_argument(
        "--critical-ranking",
        choices=list(RANK),
        type=str.lower,
        default=CRITICAL_RANKING,
        help="Flag durations with the highest calculated statistic or representative peak per site.",
    )
    args = parser.parse_args()
    main(
        args.median_rank,
        statistic=args.statistic,
        representative=args.representative,
        critical_ranking=args.critical_ranking,
    )
