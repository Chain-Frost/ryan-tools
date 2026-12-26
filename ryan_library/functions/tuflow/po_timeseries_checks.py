# ryan_library/functions/tuflow/po_timeseries_checks.py
"""Helpers for analyzing PO timeseries CSV outputs."""

from __future__ import annotations

__lazy_modules__ = ["numpy", "pandas"]

import csv
from bisect import bisect_left, bisect_right
from collections.abc import Iterable, Sequence
from dataclasses import asdict, dataclass
from math import isfinite
from pathlib import Path
from typing import Any, cast

import numpy as np
import pandas as pd
from loguru import logger
from pandas import DataFrame, Series

from ryan_library.classes import tuflow_string_classes as tsc

from .sample_validity import clean_hydraulic_samples
from .wrapper_helpers import validate_discovery_settings

# TODO: make it more like the other orchestrators for options etc. I don't think it is using the common pipeline either.


MALFORMED_INPUT_STATUSES: frozenset[str] = frozenset(
    {
        "EMPTY_FILE",
        "NO_COLUMNS",
        "DECODE_FAIL",
        "CSV_PARSE_FAIL",
        "BAD_HEADER",
        "TIME_PARSE_FAIL",
        "MALFORMED_ROW",
        "INVALID_TIME_AXIS",
    }
)


def describe_invalid_input(rows: Sequence[dict[str, object]]) -> str:
    """Summarise distinct failures from one CSV, including any missing required locations."""
    reasons: set[str] = set()
    for row in rows:
        status = str(row.get("status") or "INVALID_INPUT")
        if row.get("input_health") != "INVALID" and status not in MALFORMED_INPUT_STATUSES:
            continue
        rejected = row.get("rejection_reasons")
        if isinstance(rejected, str) and rejected:
            status = f"{status} ({rejected})"
        reasons.add(status)
    return ", ".join(sorted(reasons)) if reasons else "INVALID_INPUT"


@dataclass(frozen=True, slots=True)
class PeakCheckConfig:
    datatype_include: Sequence[str]
    datatype_case_sensitive: bool
    location_include: Sequence[str]
    location_exclude: Sequence[str]
    location_case_sensitive: bool
    warn_2hours: float
    warn_1hour: float
    flat_tol: float


@dataclass(frozen=True, slots=True)
class StabilityCheckConfig:
    datatype_include: Sequence[str]
    datatype_case_sensitive: bool
    location_include: Sequence[str]
    location_exclude: Sequence[str]
    location_case_sensitive: bool
    flat_tol: float
    diff_rel_tol: float
    diff_abs_tol: float
    max_sign_changes: int
    min_points: int


@dataclass(slots=True)
class PeakCheckResult:
    file: str
    run_code: str
    run_meta: dict[str, str]
    datatype: str
    location: str
    peak_kind: str | None
    peak_value: float | None
    peak_time: float | None
    end_time: float | None
    hours_from_end: float | None
    start_value: float | None
    end_value: float | None
    end_minus_start: float | None
    peak_above_start: float | None
    end_pct_of_peak: float | None
    status: str
    input_health: str = "OK"
    rejected_samples: int = 0
    rejection_reasons: str = ""
    hydraulic_status: str | None = None


@dataclass(slots=True)
class StabilityCheckResult:
    file: str
    run_code: str
    run_meta: dict[str, str]
    datatype: str
    location: str
    status: str
    points: int | None
    sign_changes: int | None
    nonzero_steps: int | None
    delta_tol: float | None
    value_min: float | None
    value_max: float | None
    value_range: float | None
    start_time: float | None
    end_time: float | None
    time_span: float | None
    start_value: float | None
    end_value: float | None
    max_abs_step: float | None
    mean_abs_step: float | None
    input_health: str = "OK"
    rejected_samples: int = 0
    rejection_reasons: str = ""
    hydraulic_status: str | None = None


@dataclass(slots=True)
class PoCsvData:
    df: DataFrame
    time_hours: Series
    end_row_idx: int
    end_hours: float


@dataclass(slots=True)
class QCsvData:
    df: DataFrame
    time_hours: Series


def parse_run_meta_from_filename(path: Path) -> dict[str, str]:
    p = tsc.TuflowStringParser(file_path=path)
    meta: dict[str, str] = {
        "data_type": str(p.data_type) if p.data_type is not None else "",
        "raw_run_code": p.raw_run_code,
        "trim_run_code": p.trim_run_code,
    }
    if p.tp:
        meta["TP"] = p.tp.text_repr
        if p.tp.numeric_value is not None:
            meta["TP_num"] = str(p.tp.numeric_value)
    if p.duration:
        meta["Duration"] = p.duration.text_repr
        if p.duration.numeric_value is not None:
            meta["Duration_m"] = str(p.duration.numeric_value)
    if p.aep:
        meta["AEP"] = p.aep.text_repr
        if p.aep.numeric_value is not None:
            meta["AEP_value"] = str(p.aep.numeric_value)
    for k, v in p.run_code_parts.items():
        meta[k] = v
    return meta


def _normalize_value(value: str, case_sensitive: bool) -> str:
    cleaned: str = value.strip()
    return cleaned if case_sensitive else cleaned.lower()


def _normalize_filter(values: Sequence[str], case_sensitive: bool) -> set[str]:
    return {_normalize_value(value=value, case_sensitive=case_sensitive) for value in values if value.strip()}


def add_missing_po_locations(
    rows: list[dict[str, object]],
    *,
    path: Path,
    required: Sequence[str],
    case_sensitive: bool,
) -> None:
    """Append one diagnostic per absent location after filtering a single PO file.

    A selected column establishes presence only. Sample quality and hydraulic
    findings are reported independently. A parser failure cannot prove absence.
    """
    if isinstance(required, str) or any(not name.strip() for name in required):
        msg = "required_po_locations must be a sequence of non-blank location names."
        raise ValueError(msg)
    if not required or any(row.get("status") in MALFORMED_INPUT_STATUSES for row in rows):
        return
    seen = {_normalize_value(str(row.get("location", "")), case_sensitive) for row in rows}
    missing: list[str] = []
    for name in required:
        key = _normalize_value(name, case_sensitive)
        if key not in seen:
            missing.append(name.strip())
            seen.add(key)
    if not missing:
        return
    meta = parse_run_meta_from_filename(path)
    for name in missing:
        rows.append(
            {
                **meta,
                "file": str(path),
                "run_code": meta.get("trim_run_code", path.stem),
                "datatype": "",
                "location": name,
                "status": "MISSING_LOCATION",
                "input_health": "INVALID",
                "rejection_reasons": f"No selected PO series for {name}",
            }
        )


def _datatype_allowed(dtype_name: str, include_set: set[str], case_sensitive: bool) -> bool:
    if not dtype_name:
        return False
    if not include_set:
        return False
    key: str = _normalize_value(value=dtype_name, case_sensitive=case_sensitive)
    return key in include_set


def _location_allowed(loc_name: str, include_set: set[str], exclude_set: set[str], case_sensitive: bool) -> bool:
    if not loc_name:
        return False
    key: str = _normalize_value(value=loc_name, case_sensitive=case_sensitive)
    inc_ok: bool = (not include_set) or (key in include_set)
    exc_hit: bool = key in exclude_set if exclude_set else False
    return inc_ok and not exc_hit


def _has_malformed_width(path: Path) -> bool:
    """Reject truncated and surplus-width records that pandas may silently ignore."""
    with path.open(encoding="utf-8", newline="") as source:
        expected: int | None = None
        for row in csv.reader(source, strict=True):
            if not row:
                continue
            if expected is None:
                expected = len(row)
            elif len(row) != expected:
                return True
    return False


def _valid_time_axis(time_hours: Series) -> bool:
    values = time_hours.to_numpy(dtype="float64", na_value=np.nan)
    return bool(np.isfinite(values).all() and (np.diff(values) > 0).all())


def _check_peak_config(config: PeakCheckConfig) -> None:
    values = (config.warn_1hour, config.warn_2hours, config.flat_tol)
    if not all(np.isfinite(value) and value >= 0 for value in values):
        message = "Peak warning thresholds and flat tolerance must be finite and nonnegative."
        raise ValueError(message)
    if config.warn_1hour > config.warn_2hours:
        message = "The one-hour warning threshold cannot exceed the two-hour threshold."
        raise ValueError(message)


def _check_stability_config(config: StabilityCheckConfig) -> None:
    values = (config.flat_tol, config.diff_rel_tol, config.diff_abs_tol)
    if not all(np.isfinite(value) and value >= 0 for value in values):
        message = "Stability tolerances must be finite and nonnegative."
        raise ValueError(message)
    if config.min_points < 2 or config.max_sign_changes < 0:
        message = "Minimum points must be >= 2 and allowed sign changes nonnegative."
        raise ValueError(message)


def _rejection_summary(reasons: dict[str, int]) -> str:
    return ", ".join(f"{reason}={count}" for reason, count in sorted(reasons.items()) if count)


def _parse_po_csv(
    path: Path,
    config: PeakCheckConfig | StabilityCheckConfig | None = None,
    *,
    columns: list[int] | None = None,
) -> tuple[PoCsvData | None, str | None, bool]:
    try:
        if path.stat().st_size == 0:
            return None, "EMPTY_FILE", True
    except OSError:
        pass

    try:
        if _has_malformed_width(path):
            return None, "MALFORMED_ROW", True
        if config is None and columns is None:
            df: DataFrame = pd.read_csv(
                filepath_or_buffer=path,
                header=[0, 1],
                low_memory=False,
                dtype=str,
                on_bad_lines="error",
                engine="c",
            )
        else:
            # QA reports diagnose only requested series, unlike POProcessor's
            # whole-file rejection accounting. Preserve pandas' two-row header
            # labels (including duplicate/unnamed labels) before projecting.
            header = pd.read_csv(path, header=[0, 1], nrows=0, dtype=str, engine="c")
            if not isinstance(header.columns, pd.MultiIndex):
                return None, "BAD_HEADER", True
            # Retain descriptor and time even when there are no matching
            # measurements, so malformed clocks cannot become normal skips.
            positions = columns if columns is not None else _qa_po_columns(header.columns, config)
            # Read the original two header records as ordinary rows. Dropping
            # those records rather than using physical-line skiprows preserves
            # quoted multiline fields and the parser's blank-line handling.
            df = (
                pd.read_csv(
                    path, header=None, usecols=positions, dtype=str, low_memory=False, on_bad_lines="error", engine="c"
                )
                .iloc[2:]
                .reset_index(drop=True)
            )
            df.columns = header.columns[positions]
    except pd.errors.EmptyDataError:
        return None, "NO_COLUMNS", True
    except UnicodeDecodeError:
        return None, "DECODE_FAIL", True
    except Exception:
        return None, "CSV_PARSE_FAIL", True

    if not isinstance(df.columns, pd.MultiIndex):
        return None, "BAD_HEADER", True

    keep: Series[bool] = ~df.columns.to_frame().isna().all(axis=1)
    df = df.loc[:, keep]

    if df.shape[1] == 0:
        return None, None, False
    df = df.iloc[:, 1:]
    if df.shape[1] < 1:
        return None, None, False

    time_hours: Series = pd.to_numeric(df.iloc[:, 0], errors="coerce")
    time_valid: Series = time_hours.dropna()
    if time_valid.empty:
        return None, "TIME_PARSE_FAIL", True

    if not _valid_time_axis(time_hours):
        return None, "INVALID_TIME_AXIS", True

    end_row_idx = int(time_valid.index[-1])
    end_hours = float(time_valid.iloc[-1])
    return PoCsvData(df=df, time_hours=time_hours, end_row_idx=end_row_idx, end_hours=end_hours), None, False


def _qa_po_columns(header: pd.MultiIndex, config: PeakCheckConfig | StabilityCheckConfig | None) -> list[int]:
    if config is None:
        return list(range(len(header)))
    dtype_include = _normalize_filter(config.datatype_include, config.datatype_case_sensitive)
    loc_include = _normalize_filter(config.location_include, config.location_case_sensitive)
    loc_exclude = _normalize_filter(config.location_exclude, config.location_case_sensitive)
    positions = list(range(min(2, len(header))))
    for j, (dtype_name, loc_name) in enumerate(header[2:], start=2):
        dtype_str = "" if pd.isna(dtype_name) else str(dtype_name).strip()
        loc_str = "" if pd.isna(loc_name) else str(loc_name).strip()
        if _datatype_allowed(dtype_str, dtype_include, config.datatype_case_sensitive) and _location_allowed(
            loc_str, loc_include, loc_exclude, config.location_case_sensitive
        ):
            positions.append(j)
    return positions


def _q_location(column: str) -> str:
    label = column.strip()
    if label.startswith("Q "):
        label = label[2:].strip()
    if "[" in label and "]" in label:
        label = label.split("[", maxsplit=1)[0].strip()
    return label


def _q_positions(path: Path, config: StabilityCheckConfig) -> list[int] | None:
    """Project Q stability columns only where the source clock is unambiguous."""
    include = _normalize_filter(config.location_include, config.location_case_sensitive)
    exclude = _normalize_filter(config.location_exclude, config.location_case_sensitive)
    if not include and not exclude:
        return None
    header = pd.read_csv(path, nrows=0, skipinitialspace=True, encoding="utf-8", engine="c")
    labels = [str(label) for label in header.columns]
    clocks = [i for i, label in enumerate(labels) if label.strip() in {"Time", "Time (h)", "Time(h)"}]
    if clocks not in ([0], [1]):
        return None
    return [
        i
        for i, label in enumerate(labels)
        if i <= clocks[0] or _location_allowed(_q_location(label), include, exclude, config.location_case_sensitive)
    ]


def _parse_q_csv(path: Path, config: StabilityCheckConfig | None = None) -> tuple[QCsvData | None, str | None, bool]:
    try:
        if path.stat().st_size == 0:
            return None, "EMPTY_FILE", True
    except OSError:
        pass

    try:
        if _has_malformed_width(path):
            return None, "MALFORMED_ROW", True
        df: DataFrame = pd.read_csv(
            filepath_or_buffer=path,
            usecols=_q_positions(path, config) if config is not None else None,
            header=0,
            low_memory=False,
            dtype=str,
            skipinitialspace=True,
            encoding="utf-8",
            on_bad_lines="error",
            engine="c",
        )
    except pd.errors.EmptyDataError:
        return None, "NO_COLUMNS", True
    except UnicodeDecodeError:
        return None, "DECODE_FAIL", True
    except Exception:
        return None, "CSV_PARSE_FAIL", True

    if df.empty:
        return None, "NO_DATA", True

    df = df.dropna(axis=1, how="all")
    if df.shape[1] == 0:
        return None, "NO_COLUMNS", True

    first_column: str = str(df.columns[0]).strip()
    time_aliases: set[str] = {"Time", "Time (h)", "Time(h)"}
    if first_column not in time_aliases and df.shape[1] > 1:
        df = df.iloc[:, 1:].copy()

    rename_columns: dict[object, str] = {
        column: "Time" for column in df.columns if str(column).strip() in {"Time (h)", "Time(h)"}
    }
    if rename_columns:
        df = df.rename(columns=rename_columns)

    if "Time" not in df.columns:
        return None, "TIME_PARSE_FAIL", True

    df.columns = [_q_location(str(column)) for column in df.columns]

    time_hours: Series = pd.to_numeric(df["Time"], errors="coerce")
    if time_hours.dropna().empty:
        return None, "TIME_PARSE_FAIL", True
    if not _valid_time_axis(time_hours):
        return None, "INVALID_TIME_AXIS", True

    value_columns: list[str] = [column for column in df.columns if column != "Time"]
    if not value_columns:
        return None, None, False

    return QCsvData(df=df, time_hours=time_hours), None, False


def _build_empty_stability_result(
    *,
    path: Path,
    run_code: str,
    run_meta: dict[str, str],
    status: str,
    datatype: str = "",
    location: str = "",
    points: int | None = None,
) -> StabilityCheckResult:
    return StabilityCheckResult(
        file=str(path),
        run_code=run_code,
        run_meta=run_meta,
        datatype=datatype,
        location=location,
        status=status,
        points=points,
        sign_changes=None,
        nonzero_steps=None,
        delta_tol=None,
        value_min=None,
        value_max=None,
        value_range=None,
        start_time=None,
        end_time=None,
        time_span=None,
        start_value=None,
        end_value=None,
        max_abs_step=None,
        mean_abs_step=None,
        input_health="OK" if status == "NO_DATA" else "INVALID",
    )


def _evaluate_stability_series_unchecked(
    *,
    path: Path,
    run_code: str,
    run_meta: dict[str, str],
    datatype: str,
    location: str,
    values_raw: Series,
    time_hours: Series,
    config: StabilityCheckConfig,
) -> StabilityCheckResult:
    valid_mask: Series = values_raw.notna() & time_hours.notna()
    points = int(valid_mask.sum())

    if points == 0:
        return _build_empty_stability_result(
            path=path,
            run_code=run_code,
            run_meta=run_meta,
            status="NO_DATA",
            datatype=datatype,
            location=location,
            points=0,
        )

    values_valid: Series = values_raw.loc[valid_mask].astype(dtype="float64")
    time_valid: Series = time_hours.loc[valid_mask].astype(dtype="float64")
    start_time = float(time_valid.iloc[0])
    end_time = float(time_valid.iloc[-1])
    start_value = float(values_valid.iloc[0])
    end_value = float(values_valid.iloc[-1])
    value_min = float(values_valid.min())
    value_max = float(values_valid.max())
    value_range = value_max - value_min

    if points < max(config.min_points, 2):
        return StabilityCheckResult(
            file=str(path),
            run_code=run_code,
            run_meta=run_meta,
            datatype=datatype,
            location=location,
            status="INSUFFICIENT_POINTS",
            points=points,
            sign_changes=None,
            nonzero_steps=None,
            delta_tol=None,
            value_min=value_min,
            value_max=value_max,
            value_range=value_range,
            start_time=start_time,
            end_time=end_time,
            time_span=end_time - start_time,
            start_value=start_value,
            end_value=end_value,
            max_abs_step=None,
            mean_abs_step=None,
        )

    if value_range <= config.flat_tol:
        return StabilityCheckResult(
            file=str(path),
            run_code=run_code,
            run_meta=run_meta,
            datatype=datatype,
            location=location,
            status="FLAT",
            points=points,
            sign_changes=0,
            nonzero_steps=0,
            delta_tol=None,
            value_min=value_min,
            value_max=value_max,
            value_range=value_range,
            start_time=start_time,
            end_time=end_time,
            time_span=end_time - start_time,
            start_value=start_value,
            end_value=end_value,
            max_abs_step=None,
            mean_abs_step=None,
        )

    delta_tol: float = max(config.diff_abs_tol, config.diff_rel_tol * value_range)
    diffs = np.diff(values_valid.to_numpy(dtype=float))
    abs_diffs = np.abs(diffs)
    max_abs_step: float | None = float(abs_diffs.max()) if abs_diffs.size else None
    mean_abs_step: float | None = float(abs_diffs.mean()) if abs_diffs.size else None

    if abs_diffs.size == 0:
        sign_changes = 0
        nonzero_steps = 0
    else:
        signs = np.sign(diffs)
        signs[abs_diffs <= delta_tol] = 0
        nonzero = signs[signs != 0]
        nonzero_steps = int(nonzero.size)
        if nonzero.size < 2:
            sign_changes = 0
        else:
            sign_changes = int(np.count_nonzero(nonzero[1:] * nonzero[:-1] < 0))

    status: str = "UNSTABLE" if sign_changes > config.max_sign_changes else "OK"

    return StabilityCheckResult(
        file=str(path),
        run_code=run_code,
        run_meta=run_meta,
        datatype=datatype,
        location=location,
        status=status,
        points=points,
        sign_changes=sign_changes,
        nonzero_steps=nonzero_steps,
        delta_tol=delta_tol,
        value_min=value_min,
        value_max=value_max,
        value_range=value_range,
        start_time=start_time,
        end_time=end_time,
        time_span=end_time - start_time,
        start_value=start_value,
        end_value=end_value,
        max_abs_step=max_abs_step,
        mean_abs_step=mean_abs_step,
    )


def _evaluate_stability_series(
    *,
    path: Path,
    run_code: str,
    run_meta: dict[str, str],
    datatype: str,
    location: str,
    values_raw: Series,
    time_hours: Series,
    config: StabilityCheckConfig,
) -> StabilityCheckResult:
    """Keep input integrity separate from the whole-record sign-change heuristic."""
    clean, rejected = clean_hydraulic_samples(values_raw, measurement=datatype)
    result = _evaluate_stability_series_unchecked(
        path=path,
        run_code=run_code,
        run_meta=run_meta,
        datatype=datatype,
        location=location,
        values_raw=clean,
        time_hours=time_hours,
        config=config,
    )
    result.hydraulic_status = result.status
    result.rejected_samples = sum(rejected.values())
    result.rejection_reasons = _rejection_summary(rejected)
    if result.rejected_samples:
        result.input_health = "PARTIAL" if result.points else "INVALID"
        if result.points and result.status in {"OK", "FLAT"}:
            result.status = "PARTIAL_DATA"
    return result


def analyze_peak_csv(path: Path, config: PeakCheckConfig) -> list[PeakCheckResult]:
    _check_peak_config(config)
    results: list[PeakCheckResult] = []

    run_meta: dict[str, str] = parse_run_meta_from_filename(path)
    run_code: str = run_meta.get("trim_run_code", path.stem)

    parsed, parse_status, emit_row = _parse_po_csv(path=path, config=config)
    if parsed is None:
        if parse_status is not None and emit_row:
            results.append(
                PeakCheckResult(
                    file=str(path),
                    run_code=run_code,
                    run_meta=run_meta,
                    datatype="",
                    location="",
                    peak_kind=None,
                    peak_value=None,
                    peak_time=None,
                    end_time=None,
                    hours_from_end=None,
                    start_value=None,
                    end_value=None,
                    end_minus_start=None,
                    peak_above_start=None,
                    end_pct_of_peak=None,
                    status=parse_status,
                    input_health="OK" if parse_status == "NO_DATA" else "INVALID",
                )
            )
        return results

    dtype_include: set[str] = _normalize_filter(config.datatype_include, config.datatype_case_sensitive)
    loc_include: set[str] = _normalize_filter(config.location_include, config.location_case_sensitive)
    loc_exclude: set[str] = _normalize_filter(config.location_exclude, config.location_case_sensitive)

    df: DataFrame = parsed.df
    time_hours: Series = parsed.time_hours
    end_row_idx: int = parsed.end_row_idx
    end_hours: float = parsed.end_hours

    time_col_idx = 0
    for j, (dtype_name, loc_name) in enumerate(df.columns):
        if j == time_col_idx:
            continue

        dtype_str: str = "" if pd.isna(dtype_name) else str(dtype_name).strip()
        loc_str: str = "" if pd.isna(loc_name) else str(loc_name).strip()

        if not _datatype_allowed(
            dtype_name=dtype_str, include_set=dtype_include, case_sensitive=config.datatype_case_sensitive
        ):
            continue
        if not _location_allowed(
            loc_name=loc_str,
            include_set=loc_include,
            exclude_set=loc_exclude,
            case_sensitive=config.location_case_sensitive,
        ):
            continue

        values_raw, rejected = clean_hydraulic_samples(df.iloc[:, j], measurement=dtype_str)
        rejected_count = sum(rejected.values())
        if values_raw.notna().sum() == 0:
            results.append(
                PeakCheckResult(
                    file=str(path),
                    run_code=run_code,
                    run_meta=run_meta,
                    datatype=dtype_str,
                    location=loc_str,
                    peak_kind=None,
                    peak_value=None,
                    peak_time=None,
                    end_time=end_hours,
                    hours_from_end=None,
                    start_value=None,
                    end_value=None,
                    end_minus_start=None,
                    peak_above_start=None,
                    end_pct_of_peak=None,
                    status="NO_DATA",
                    input_health="INVALID" if rejected_count else "OK",
                    rejected_samples=rejected_count,
                    rejection_reasons=_rejection_summary(rejected),
                )
            )
            continue

        first_valid: Series = values_raw.dropna()
        start_value = float(first_valid.iloc[0])

        end_cell = values_raw.iloc[end_row_idx]
        end_value: float | None = float(end_cell) if pd.notna(end_cell) else None
        end_minus_start: float | None = (end_value - start_value) if end_value is not None else None

        values_rel: Series = values_raw - start_value
        abs_rel: Series = values_rel.abs()
        try:
            peak_idx = int(cast("int | float | str", abs_rel.idxmax(skipna=True)))
        except (TypeError, ValueError):
            peak_idx = int(np.nanargmax(abs_rel.to_numpy()))

        peak_rel = values_rel.iloc[peak_idx]
        peak_value = values_raw.iloc[peak_idx]
        peak_time_val = time_hours.iloc[peak_idx]

        peak_rel_f: float | None = float(peak_rel) if pd.notna(peak_rel) else None
        peak_value_f: float | None = float(peak_value) if pd.notna(peak_value) else None
        peak_hours_f: float | None = float(peak_time_val) if pd.notna(peak_time_val) else None

        if peak_rel_f is None or abs(peak_rel_f) <= config.flat_tol:
            peak_kind: str = "flat"
        else:
            peak_kind = "max" if peak_rel_f > 0.0 else "min"

        denom: float | None = abs(peak_value_f - start_value) if (peak_value_f is not None) else None
        numer: float | None = abs(end_value - start_value) if (end_value is not None) else None
        if denom is not None and denom > config.flat_tol and numer is not None:
            end_pct_of_peak: float | None = 100.0 * (numer / denom)
        elif denom is not None and denom <= config.flat_tol:
            end_pct_of_peak = 0.0 if (numer is not None and numer <= config.flat_tol) else None
        else:
            end_pct_of_peak = None

        peak_above_start: float | None = (peak_value_f - start_value) if (peak_value_f is not None) else None

        if peak_hours_f is None:
            peak_status: str = "TIME_PARSE_FAIL"
            hours_from_end: float | None = None
        else:
            hours_from_end = end_hours - peak_hours_f
            peak_status = (
                "WARN_1H"
                if hours_from_end < config.warn_1hour
                else ("WARN_2H" if hours_from_end < config.warn_2hours else "OK")
            )

        results.append(
            PeakCheckResult(
                file=str(path),
                run_code=run_code,
                run_meta=run_meta,
                datatype=dtype_str,
                location=loc_str,
                peak_kind=peak_kind,
                peak_value=peak_value_f,
                peak_time=peak_hours_f,
                end_time=end_hours,
                hours_from_end=hours_from_end,
                start_value=start_value,
                end_value=end_value,
                end_minus_start=end_minus_start,
                peak_above_start=peak_above_start,
                end_pct_of_peak=end_pct_of_peak,
                status="PARTIAL_DATA" if rejected_count else peak_status,
                input_health="PARTIAL" if rejected_count else "OK",
                rejected_samples=rejected_count,
                rejection_reasons=_rejection_summary(rejected),
                hydraulic_status=peak_status,
            )
        )

    return results


def analyze_stability_csv(path: Path, config: StabilityCheckConfig) -> list[StabilityCheckResult]:
    _check_stability_config(config)
    results: list[StabilityCheckResult] = []

    run_meta: dict[str, str] = parse_run_meta_from_filename(path)
    run_code: str = run_meta.get("trim_run_code", path.stem)

    parsed, parse_status, emit_row = _parse_po_csv(path=path, config=config)
    if parsed is None:
        if parse_status is not None and emit_row:
            results.append(
                _build_empty_stability_result(
                    path=path,
                    run_code=run_code,
                    run_meta=run_meta,
                    status=parse_status,
                )
            )
        return results

    dtype_include: set[str] = _normalize_filter(config.datatype_include, config.datatype_case_sensitive)
    loc_include: set[str] = _normalize_filter(config.location_include, config.location_case_sensitive)
    loc_exclude: set[str] = _normalize_filter(config.location_exclude, config.location_case_sensitive)

    df: DataFrame = parsed.df
    time_hours = parsed.time_hours

    time_col_idx = 0
    for j, (dtype_name, loc_name) in enumerate(df.columns):
        if j == time_col_idx:
            continue

        dtype_str: str = "" if pd.isna(dtype_name) else str(dtype_name).strip()
        loc_str: str = "" if pd.isna(loc_name) else str(loc_name).strip()

        if not _datatype_allowed(dtype_str, dtype_include, config.datatype_case_sensitive):
            continue
        if not _location_allowed(loc_str, loc_include, loc_exclude, config.location_case_sensitive):
            continue

        values_raw: Series = pd.to_numeric(df.iloc[:, j], errors="coerce")
        results.append(
            _evaluate_stability_series(
                path=path,
                run_code=run_code,
                run_meta=run_meta,
                datatype=dtype_str,
                location=loc_str,
                values_raw=values_raw,
                time_hours=time_hours,
                config=config,
            )
        )

    return results


def analyze_stability_q_csv(path: Path, config: StabilityCheckConfig) -> list[StabilityCheckResult]:
    _check_stability_config(config)
    results: list[StabilityCheckResult] = []

    run_meta: dict[str, str] = parse_run_meta_from_filename(path)
    run_code: str = run_meta.get("trim_run_code", path.stem)

    parsed, parse_status, emit_row = _parse_q_csv(path=path, config=config)
    if parsed is None:
        if parse_status is not None and emit_row:
            results.append(
                _build_empty_stability_result(
                    path=path,
                    run_code=run_code,
                    run_meta=run_meta,
                    status=parse_status,
                    datatype="Q",
                )
            )
        return results

    dtype_include: set[str] = _normalize_filter(
        values=config.datatype_include, case_sensitive=config.datatype_case_sensitive
    )
    loc_include: set[str] = _normalize_filter(
        values=config.location_include, case_sensitive=config.location_case_sensitive
    )
    loc_exclude: set[str] = _normalize_filter(
        values=config.location_exclude, case_sensitive=config.location_case_sensitive
    )

    if not _datatype_allowed(dtype_name="Q", include_set=dtype_include, case_sensitive=config.datatype_case_sensitive):
        return results

    for column in parsed.df.columns:
        if column == "Time":
            continue

        loc_str: str = str(column).strip()
        if not _location_allowed(
            loc_name=loc_str,
            include_set=loc_include,
            exclude_set=loc_exclude,
            case_sensitive=config.location_case_sensitive,
        ):
            continue

        values_raw: Series = pd.to_numeric(arg=parsed.df[column], errors="coerce")
        results.append(
            _evaluate_stability_series(
                path=path,
                run_code=run_code,
                run_meta=run_meta,
                datatype="Q",
                location=loc_str,
                values_raw=values_raw,
                time_hours=parsed.time_hours,
                config=config,
            )
        )

    return results


def flatten_peak_results(results: Sequence[PeakCheckResult]) -> list[dict[str, object]]:
    return [_flatten_result(result) for result in results]


def flatten_stability_results(results: Sequence[StabilityCheckResult]) -> list[dict[str, object]]:
    return [_flatten_result(result) for result in results]


def _flatten_result(result: PeakCheckResult | StabilityCheckResult) -> dict[str, object]:
    base: dict[str, Any] = asdict(result)
    meta = base.pop("run_meta", {})
    row: dict[str, object] = base
    for k, v in meta.items():
        if k in row:
            row[f"{k}_meta"] = v
        else:
            row[k] = v
    return row


def normalize_result_types(
    result_types: Sequence[str] | None, accepted: tuple[str, ...], default: tuple[str, ...], *, strict: bool = False
) -> tuple[str, ...]:
    """Normalize result families, rejecting explicit empty or invalid selections in strict mode."""
    if result_types is None:
        return default

    normalized: list[str] = []
    accepted_lookup: dict[str, str] = {value.lower(): value for value in accepted}
    for raw_value in result_types:
        value: str = str(raw_value).strip()
        if not value:
            continue
        if value.lower() == "all":
            for acc in accepted:
                if acc not in normalized:
                    normalized.append(acc)
            continue
        canonical: str | None = accepted_lookup.get(value.lower())
        if canonical is None:
            if strict:
                message = f"Unsupported timeseries result type {value!r}; accepted: {', '.join(accepted)}, all"
                raise ValueError(message)
            logger.warning(
                "Skipping unsupported result type '{}'. Accepted values: {}, all.", value, ", ".join(accepted)
            )
            continue
        if canonical not in normalized:
            normalized.append(canonical)

    if strict and not normalized:
        message = "No timeseries result types selected"
        raise ValueError(message)
    return tuple(normalized) or default


def collect_timeseries_files(
    paths_to_process: Sequence[Path],
    result_types: Sequence[str],
    result_type_globs: dict[str, str],
) -> list[tuple[Path, str]]:
    """Find timeseries files across multiple result types, rejecting invalid input roots."""
    validate_discovery_settings(
        paths_to_process=paths_to_process,
        selected_data_types=result_types,
        accepted_data_types=result_type_globs.keys(),
        context="TUFLOW timeseries CSV discovery",
    )
    files: list[tuple[Path, str]] = []
    seen: set[tuple[Path, str]] = set()
    for root in paths_to_process:
        path = Path(root).expanduser()
        for result_type in result_types:
            csv_glob: str = result_type_globs.get(result_type, "")
            if not csv_glob:
                continue
            for match in path.rglob(csv_glob):
                key: tuple[Path, str] = (match, result_type)
                if key in seen:
                    continue
                seen.add(key)
                files.append(key)
    return sorted(files)


def collect_po_csv_files(paths_to_process: Sequence[Path], csv_glob: str) -> list[Path]:
    """Find PO CSV files matching a glob."""
    return [path for path, _ in collect_timeseries_files(paths_to_process, ("PO",), {"PO": csv_glob})]


def order_dataframe_columns(df: pd.DataFrame, first_cols: list[str]) -> pd.DataFrame:
    """Reorder a DataFrame so specific columns come first if they exist."""
    if df.empty:
        return df
    ordered: list[str] = [c for c in first_cols if c in df.columns] + [c for c in df.columns if c not in first_cols]
    return df.reindex(columns=ordered)


def _wave_po_columns(path: Path, measurement: str) -> dict[str, tuple[int, str]]:
    try:
        with path.open(encoding="utf-8-sig", newline="") as stream:
            rows = (
                row for row in csv.reader(stream, strict=True) if row and not (len(row) == 1 and not row[0].strip())
            )
            kinds, names = next(rows, list[str]()), next(rows, list[str]())
    except (OSError, UnicodeError, csv.Error) as exc:
        msg = "CSV_PARSE_FAIL"
        raise ValueError(msg) from exc
    if len(names) < 3 or len(kinds) != len(names) or names[1].strip().casefold() != "time":
        msg = "Expected two PO headers with Time in the second column"
        raise ValueError(msg)
    result: dict[str, tuple[int, str]] = {}
    seen: set[str] = set()
    for index, kind in enumerate(kinds[2:], start=2):
        if kind.strip().casefold() != measurement.strip().casefold():
            continue
        name = names[index].strip()
        if not name or name.casefold() in seen:
            msg = f"Blank or duplicate PO location for {measurement}: {name!r}"
            raise ValueError(msg)
        seen.add(name.casefold())
        result[name] = index, kind
    if not result:
        msg = f"No PO locations for {measurement!r}"
        raise ValueError(msg)
    return result


def select_po_locations(available: Iterable[str], requested: Iterable[str] | None) -> tuple[str, ...]:
    """Return requested exact labels in source order and reject missing locations."""
    labels = tuple(available)
    if requested is None:
        return labels
    if isinstance(requested, str):
        msg = "Pass PO locations as a collection of labels"
        raise TypeError(msg)
    wanted = {label.strip() for label in requested}
    if not wanted or not wanted <= set(labels):
        msg = f"Missing or empty PO location selection: {sorted(wanted - set(labels))}"
        raise ValueError(msg)
    return tuple(label for label in labels if label in wanted)


def po_time_slice(hours: Sequence[float], start_h: float | None, end_h: float | None) -> slice:
    """Locate an inclusive model-hour window on an already validated source clock."""
    if any(value is not None and not isfinite(value) for value in (start_h, end_h)) or (
        start_h is not None and end_h is not None and start_h > end_h
    ):
        msg = "Supply finite PO window bounds in ascending order"
        raise ValueError(msg)
    left = 0 if start_h is None else bisect_left(hours, start_h)
    right = len(hours) if end_h is None else bisect_right(hours, end_h)
    if right <= left:
        msg = "No PO observations in the selected time window"
        raise ValueError(msg)
    return slice(left, right)


def read_po_measurement(
    path: Path,
    measurement: str,
    *,
    locations: Iterable[str] | None = None,
    start_h: float | None = None,
    end_h: float | None = None,
) -> tuple[list[float], dict[str, list[float]]]:
    """Project one measurement and optional locations before materializing CSV columns.

    The complete source clock, row widths and measurement labels are checked.
    Window bounds are inclusive model hours. Keep rejected ordinates as NaN.
    """
    available = _wave_po_columns(path, measurement)
    names = select_po_locations(available, locations)
    columns = [0, 1, *(available[name][0] for name in names)]
    data, reason, _ = _parse_po_csv(path, columns=columns)
    if data is None:
        raise ValueError(reason or "Missing PO data")
    hours: list[float] = data.time_hours.to_numpy(dtype="float64").tolist()
    window = po_time_slice(hours, start_h, end_h)
    result: dict[str, list[float]] = {}
    for index, name in enumerate(names, start=1):
        values, _ = clean_hydraulic_samples(data.df.iloc[window, index], measurement=available[name][1])
        result[name] = values.to_numpy(dtype="float64", na_value=np.nan).tolist()
    return hours[window], result
