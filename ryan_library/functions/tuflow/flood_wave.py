"""Station-based PO timing and review flags for one explicitly selected measurement."""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from itertools import pairwise
from math import isfinite
from pathlib import Path
from types import MappingProxyType

from ..hydrology.closure_intervals import ClosureInterval, calculate_closure_intervals, validate_time_axis
from ._cache_policy import CacheMode as POWaveCacheMode
from ._cache_policy import validate_cache_mode
from .po_measurement_cache import read_cached_po_measurement
from .po_timeseries_checks import po_time_slice, read_po_measurement, select_po_locations


@dataclass(frozen=True, slots=True)
class RateFlag:
    """Observed step whose absolute slope exceeds the supplied review limit."""

    start_h: float
    end_h: float
    rate_per_h: float


@dataclass(frozen=True, slots=True)
class Oscillation:
    """One uninterrupted burst of rapid, alternating sample-to-sample slopes."""

    start_h: float
    end_h: float
    reversals: int
    largest_abs_rate_per_h: float


def _validate_reversals(minimum: int | None) -> None:
    if minimum is not None and (type(minimum) is not int or minimum < 2):
        msg = "Require at least two consecutive rate reversals for oscillation screening"
        raise ValueError(msg)


def _oscillations(flags: Sequence[RateFlag], minimum: int | None) -> tuple[Oscillation, ...]:
    if minimum is None:
        return ()
    _validate_reversals(minimum)
    bursts: list[Oscillation] = []
    start = 0
    # A slow step was omitted from flags. Its time gap must break the run.
    for index, step in enumerate(flags):
        if index + 1 < len(flags):
            following = flags[index + 1]
            if step.end_h == following.start_h and (step.rate_per_h > 0) != (following.rate_per_h > 0):
                continue
        if index - start >= minimum:
            largest = max(abs(item.rate_per_h) for item in flags[start : index + 1])
            bursts.append(Oscillation(flags[start].start_h, step.end_h, index - start, largest))
        start = index + 1
    return tuple(bursts)


@dataclass(frozen=True, slots=True)
class Wave:
    """Times use model hours, values use source units. Recession is a positive magnitude."""

    arrival_h: float | None
    final_fall_h: float | None
    duration_h: float
    intervals: tuple[ClosureInterval, ...]
    peak: float
    first_peak_h: float
    peak_samples: int
    max_rise_per_h: float
    max_recession_per_h: float
    rate_flags: tuple[RateFlag, ...]
    warnings: tuple[str, ...]
    oscillations: tuple[Oscillation, ...] = ()


def analyse_wave(
    hours: Sequence[float],
    values: Sequence[float],
    *,
    threshold: float,
    max_gap_h: float,
    rate_limit: float,
    min_reversals: int | None = None,
) -> Wave:
    """Find strict exceedances and timestamp abrupt changes in a signed series.

    Parameters
    ----------
    hours, values
        Model hours and coincident observations in one source unit, in original order.
    threshold, max_gap_h, rate_limit
        Threshold in source units, maximum sample spacing in hours and absolute rate
        limit in source units per hour. Equality at the limit is allowed.
    min_reversals
        Optional minimum number of consecutive changes of slope sign, at least two.
        Every step in the burst must strictly exceed the absolute rate limit.

    Returns
    -------
    Wave
        Linear crossings without extrapolation. Censored ends have unknown crossing time.
        The earliest observed maximum wins ties. No smoothing or peak interpolation.

    Raises
    ------
    ValueError
        Invalid limits, gaps, fewer than two samples, nonfinite input or derived slope.

    Examples
    --------
    >>> analyse_wave([0, 1, 2], [0, 2, 0], threshold=1, max_gap_h=1, rate_limit=2).arrival_h
    0.5
    """
    if len(hours) < 2 or not isfinite(rate_limit) or rate_limit <= 0:
        msg = "Require at least two samples and a positive finite rate limit"
        raise ValueError(msg)
    timing = calculate_closure_intervals(hours, values, threshold, max_gap_hours=max_gap_h)
    slopes = [
        RateFlag(a, b, (right - left) / (b - a))
        for (a, b), (left, right) in zip(pairwise(hours), pairwise(values), strict=True)
    ]
    if not all(isfinite(step.rate_per_h) for step in slopes):
        msg = "Nonfinite rate"
        raise ValueError(msg)
    peak = max(values)
    peaks = [time for time, value in zip(hours, values, strict=True) if value == peak]
    flags = tuple(step for step in slopes if abs(step.rate_per_h) > rate_limit)
    bursts = _oscillations(flags, min_reversals)
    warnings = {
        "censored": timing.censored,
        "multiple_exceedances": timing.closure_count > 1,
        "peak_at_boundary": peak in (values[0], values[-1]),
        "tied_peak": len(peaks) > 1,
        "rapid_change": bool(flags),
        "oscillation": bool(bursts),
    }
    return Wave(
        timing.first_closure_hours,
        timing.final_reopening_hours,
        timing.total_hours,
        timing.intervals,
        peak,
        peaks[0],
        len(peaks),
        max(0.0, *(step.rate_per_h for step in slopes)),
        max(0.0, -min(step.rate_per_h for step in slopes)),
        flags,
        tuple(key for key, active in warnings.items() if active),
        bursts,
    )


@dataclass(frozen=True, slots=True)
class Station:
    name: str
    wave: Wave | None
    arrival_lag_h: float | None
    peak_lag_h: float | None
    error: str | None


def _lag(time: float | None, origin: float | None) -> float | None:
    return None if time is None or origin is None else time - origin


def unique_peak_time(wave: Wave | None) -> float | None:
    """Return a comparable interior peak time, omitting tied and boundary peaks."""
    if wave is None or wave.peak_samples != 1 or "peak_at_boundary" in wave.warnings:
        return None
    return wave.first_peak_h


@dataclass(frozen=True, slots=True)
class WaveReview:
    """Station results and the optional cache receipt, excluding raw series."""

    stations: list[Station]
    cache: dict[str, str | None] | None


@dataclass(frozen=True, slots=True)
class POWaveMeasurement:
    """Source observations that can be reviewed repeatedly with different settings."""

    source: Path
    measurement: str
    hours: tuple[float, ...]
    records: Mapping[str, tuple[float, ...]]
    cache: Mapping[str, str | None] | None


def load_po_wave_measurement(
    source: Path,
    measurement: str,
    *,
    cache_dir: Path | None = None,
    cache_mode: POWaveCacheMode | None = None,
    locations: Iterable[str] | None = None,
    start_h: float | None = None,
    end_h: float | None = None,
) -> POWaveMeasurement:
    """Load one PO measurement and optional station/hour selection for repeated analyses.

    Measurement names match case-insensitively. Location names match exactly after
    trimming and retain source order. The inclusive time window retains observed
    samples only. No endpoints are interpolated. The source clock and CSV widths
    are validated in full. Cached entries always store the complete measurement.
    """
    if not measurement.strip():
        msg = "Supply a PO measurement"
        raise ValueError(msg)
    mode = cache_mode if cache_mode is not None else ("off" if cache_dir is None else "auto")
    validate_cache_mode(mode)
    receipt: dict[str, str | None] | None = None
    if mode == "off":
        hours, records = read_po_measurement(source, measurement, locations=locations, start_h=start_h, end_h=end_h)
    else:
        if cache_dir is None:
            msg = "Supply a cache directory for enabled PO cache modes"
            raise ValueError(msg)
        cached = read_cached_po_measurement(source, measurement, cache_dir=cache_dir, cache_mode=mode)
        window = po_time_slice(cached.hours, start_h, end_h)
        hours = cached.hours[window] if start_h is not None or end_h is not None else cached.hours
        records = {name: cached.records[name] for name in select_po_locations(cached.records, locations)}
        if start_h is not None or end_h is not None:
            records = {name: values[window] for name, values in records.items()}
        receipt = {
            "status": cached.status,
            "key": cached.key,
            "source_sha256": cached.source_sha256,
            "reason": cached.reason,
        }
    return POWaveMeasurement(
        source.absolute(),
        measurement.strip(),
        tuple(hours),
        MappingProxyType({name: tuple(values) for name, values in records.items()}),
        None if receipt is None else MappingProxyType(receipt),
    )


def review_po_waves(
    source: Path,
    *,
    measurement: str,
    threshold: float,
    max_gap_h: float,
    rate_limit: float,
    reference: str | None,
    min_reversals: int | None = None,
    cache_dir: Path | None = None,
    cache_mode: POWaveCacheMode | None = None,
) -> list[Station]:
    """Return station results only. Use review_po_wave_report to also inspect cache provenance."""
    return review_po_wave_report(
        source,
        measurement=measurement,
        threshold=threshold,
        max_gap_h=max_gap_h,
        rate_limit=rate_limit,
        reference=reference,
        min_reversals=min_reversals,
        cache_dir=cache_dir,
        cache_mode=cache_mode,
    ).stations


def review_po_wave_report(
    source: Path,
    *,
    measurement: str,
    threshold: float,
    max_gap_h: float,
    rate_limit: float,
    reference: str | None,
    min_reversals: int | None = None,
    cache_dir: Path | None = None,
    cache_mode: POWaveCacheMode | None = None,
) -> WaveReview:
    """Compare all selected stations in one PO file. Signed lags are station minus reference.

    Omit the reference to suppress lags. No wave matching across multiple exceedances
    is inferred. An invalid station remains visible and cannot contribute a lag.
    Supply cache_dir to persist parsed source data. All thresholds, flags and lags
    are evaluated anew on every call, including cache hits.
    """
    if not measurement.strip() or not isfinite(threshold) or not isfinite(rate_limit) or rate_limit <= 0:
        msg = "Supply a measurement, finite threshold and positive finite rate limit"
        raise ValueError(msg)
    _validate_wave_settings(threshold, max_gap_h, rate_limit, min_reversals)
    observations = load_po_wave_measurement(source, measurement, cache_dir=cache_dir, cache_mode=cache_mode)
    return _review_loaded_po_wave(observations, threshold, max_gap_h, rate_limit, reference, min_reversals)


def _validate_wave_settings(threshold: float, max_gap_h: float, rate_limit: float, min_reversals: int | None) -> None:
    if not isfinite(threshold) or not isfinite(rate_limit) or rate_limit <= 0:
        msg = "Supply a finite threshold and a positive finite rate limit"
        raise ValueError(msg)
    _validate_reversals(min_reversals)
    if not isfinite(max_gap_h) or max_gap_h <= 0:
        msg = "Supply a finite positive maximum gap in hours"
        raise ValueError(msg)


def review_loaded_po_wave(
    measurement: POWaveMeasurement,
    *,
    threshold: float,
    max_gap_h: float,
    rate_limit: float,
    reference: str | None,
    min_reversals: int | None = None,
) -> WaveReview:
    """Recompute station diagnostics from an existing measurement without reading its source."""
    _validate_wave_settings(threshold, max_gap_h, rate_limit, min_reversals)
    return _review_loaded_po_wave(measurement, threshold, max_gap_h, rate_limit, reference, min_reversals)


def _review_loaded_po_wave(
    measurement: POWaveMeasurement,
    threshold: float,
    max_gap_h: float,
    rate_limit: float,
    reference: str | None,
    min_reversals: int | None,
) -> WaveReview:
    hours, records = measurement.hours, measurement.records
    validate_time_axis(hours, max_gap_hours=max_gap_h)
    if reference is not None and reference not in records:
        msg = f"Missing reference station {reference!r}"
        raise ValueError(msg)
    waves: dict[str, Wave] = {}
    errors: dict[str, str] = {}
    for name, values in records.items():
        try:
            waves[name] = analyse_wave(
                hours,
                values,
                threshold=threshold,
                max_gap_h=max_gap_h,
                rate_limit=rate_limit,
                min_reversals=min_reversals,
            )
        except ValueError as exc:
            errors[name] = str(exc)
    origin = waves.get(reference) if reference is not None else None
    stations = [
        Station(
            name,
            wave,
            _lag(wave.arrival_h if wave else None, origin.arrival_h if origin else None),
            _lag(unique_peak_time(wave), unique_peak_time(origin)),
            errors.get(name),
        )
        for name in records
        for wave in [waves.get(name)]
    ]
    return WaveReview(stations, None if measurement.cache is None else dict(measurement.cache))
