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
    """Observed step whose absolute slope exceeds the supplied review limit.

    Attributes
    ----------
    start_h, end_h : float
        Model hours of the two adjacent samples bounding the step.
    rate_per_h : float
        Signed change in the measurement divided by elapsed hours, in source units
        per hour.
    """

    start_h: float
    end_h: float
    rate_per_h: float


@dataclass(frozen=True, slots=True)
class Oscillation:
    """One uninterrupted burst of rapid, alternating sample-to-sample slopes.

    Attributes
    ----------
    start_h, end_h : float
        Model hours bounding the burst, from the start of the first flagged step
        to the end of the last.
    reversals : int
        Number of sign changes between consecutive flagged steps.
    largest_abs_rate_per_h : float
        Maximum absolute step slope in the burst, in source units per hour.
    """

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
    """Threshold timing, observed extrema and review flags for one series.

    Attributes
    ----------
    arrival_h, final_fall_h : float or None
        First upward and final downward threshold crossings, in model hours.
        Each is None if its crossing is unobserved or there is no exceedance.
    duration_h : float
        Sum of observed exceedance lengths in hours, zero for no exceedance and a
        lower bound when any interval is censored.
    intervals : tuple of ClosureInterval
        Strict exceedance intervals in chronological order, with censoring flags
        at observation boundaries when a crossing is unobserved.
    peak : float
        Largest signed observed value, in source units.
    first_peak_h : float
        Model hour of the first sample at the observed peak.
    peak_samples : int
        Number of samples whose values equal the observed peak.
    max_rise_per_h, max_recession_per_h : float
        Largest observed rising and falling slope magnitudes, respectively, in
        source units per hour. Zero indicates no slope in that direction.
    rate_flags : tuple of RateFlag
        Chronological steps with absolute slope strictly above the rate limit.
    warnings : tuple of str
        Active flags in reporting order: ``censored``, ``multiple_exceedances``,
        ``peak_at_boundary``, ``tied_peak``, ``rapid_change`` and ``oscillation``.
    oscillations : tuple of Oscillation
        Chronological qualifying bursts of alternating rapid steps. Empty when
        screening is disabled or no burst qualifies.
    """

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
    """Find strict threshold exceedances and abrupt changes in a signed series.

    Parameters
    ----------
    hours : sequence of float
        At least two finite, strictly increasing model hours in original order.
        Uneven spacing is supported within the permitted maximum gap.
    values : sequence of float
        One finite signed observation per model hour, in a single source unit.
        Use the same vertical datum for level measurements and their threshold.
    threshold : float
        Finite level in source units. Equality lies outside an exceedance, even
        between two above-threshold samples.
    max_gap_h : float
        Positive finite maximum supported spacing in hours. The spacing check
        allows for floating-point rounding in timestamps and gap arithmetic.
    rate_limit : float
        Positive finite limit in source units per hour. Only steps strictly above
        the limit in absolute magnitude are flagged.
    min_reversals : int or None, optional
        Minimum number of consecutive slope sign changes within a burst of
        flagged steps, an integer of at least two. None disables screening.

    Returns
    -------
    Wave
        Interpolated crossings and observed exceedance duration in hours, the
        observed peak, slope magnitudes and review flags.

    Raises
    ------
    ValueError
        If a setting is invalid, the clock is invalid or unsupported, fewer than
        two samples are provided, the values do not match the clock, or a sample
        or derived slope is nonfinite.

    See Also
    --------
    ryan_hydrology.functions.hydrology.closure_intervals.calculate_closure_intervals
        Strict exceedance intervals and censoring used for the timing results.

    Notes
    -----
    For adjacent times ``t0``, ``t1`` and values ``v0``, ``v1``, the
    step slope is ``(v1 - v0) / (t1 - t0)``. A bracketed threshold crossing
    is placed by linear interpolation within the step. Censored intervals
    contribute only their observed duration. The earliest observed maximum wins
    ties. Missing observations invalidate the series. Screening uses the observed
    sampling cadence without smoothing, extrapolation or peak interpolation.
    A rapid slope or burst flags a step for review and does not establish model
    instability.

    Examples
    --------
    Zero is a valid observation and helps bracket both crossings.

    >>> wave = analyse_wave([0, 1, 2], [0, 2, 0], threshold=1, max_gap_h=1, rate_limit=2)
    >>> (wave.arrival_h, wave.final_fall_h, wave.duration_h, wave.rate_flags)
    (0.5, 1.5, 1.0, ())

    A missing value invalidates the series instead of contributing zero or
    being bridged as an observation gap.

    >>> analyse_wave([0, 1, 2], [0, 2, float("nan")], threshold=1, max_gap_h=1, rate_limit=2)
    Traceback (most recent call last):
        ...
    ValueError: Hydraulic values must be finite and match the time axis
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
    """Wave diagnostics and optional reference comparison for one named station.

    Attributes
    ----------
    name : str
        Station label from the PO source.
    wave : Wave or None
        Station timing and review flags, or None if its series was rejected.
    arrival_lag_h, peak_lag_h : float or None
        Station time minus reference time in hours, when both times are available.
        Peaks must be unique and interior at both stations.
    error : str or None
        Validation message for a rejected station, otherwise None.
    """

    name: str
    wave: Wave | None
    arrival_lag_h: float | None
    peak_lag_h: float | None
    error: str | None


def _lag(time: float | None, origin: float | None) -> float | None:
    return None if time is None or origin is None else time - origin


def unique_peak_time(wave: Wave | None) -> float | None:
    """Return the model hour of a unique interior observed peak.

    Parameters
    ----------
    wave : Wave or None
        Station review to use for comparison, or None when unavailable.

    Returns
    -------
    float or None
        Peak model hour, or None for an unavailable wave or a tied or boundary peak.
    """
    if wave is None or wave.peak_samples != 1 or "peak_at_boundary" in wave.warnings:
        return None
    return wave.first_peak_h


@dataclass(frozen=True, slots=True)
class WaveReview:
    """Station results and optional PO cache provenance.

    Attributes
    ----------
    stations : list of Station
        Results in source station order, including rejected series.
    cache : dict or None
        Cache receipt when caching was enabled. Keys are ``status``, ``key``,
        ``source_sha256`` and ``reason``. Fields unavailable for the reported
        status are None. The digest identifies the source contents when verified.
    """

    stations: list[Station]
    cache: dict[str, str | None] | None


@dataclass(frozen=True, slots=True)
class POWaveMeasurement:
    """Source observations that can be reviewed repeatedly with different settings.

    Attributes
    ----------
    source : pathlib.Path
        Absolute source PO CSV path.
    measurement : str
        Trimmed measurement name requested from the source.
    hours : tuple of float
        Selected observed model hours in original order.
    records : mapping of str to tuple of float
        Station labels in source order mapped to values aligned with ``hours``.
        Values retain source units and datum. Rejected ordinates are NaN.
    cache : mapping or None
        Cache receipt with the fields described by ``WaveReview.cache``, or None
        when caching is off.
    """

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
    """Load one PO measurement and an optional station or time selection.

    Parameters
    ----------
    source : pathlib.Path
        Original two-header PO CSV with a common model-hour clock.
    measurement : str
        Measurement label, matched case-insensitively after trimming.
    cache_dir : pathlib.Path or None, optional
        Cache directory, required when caching is enabled.
    cache_mode : {'off', 'auto', 'readonly', 'refresh'} or None, optional
        Cache policy. None defaults to off without a directory and auto with one.
        Read-only requires a verified hit. Refresh parses the source again.
    locations : iterable of str or None, optional
        Exact station labels after trimming. None selects all stations. Selected
        stations retain source order.
    start_h, end_h : float or None, optional
        Inclusive lower and upper bounds in model hours. None leaves the
        corresponding side unbounded.

    Returns
    -------
    POWaveMeasurement
        Source path, aligned observations and optional cache receipt. Values are
        in source units and retain the source datum. Missing or rejected samples
        are represented by NaN.

    Raises
    ------
    TypeError
        If `locations` is passed as a single string.
    ValueError
        If the measurement or selected stations are unavailable, the file
        cannot be parsed or has an invalid clock, the window is invalid or empty,
        or the cache options or verification are invalid.

    Notes
    -----
    The window retains observed samples only. The complete source clock and
    CSV widths are validated. Cache entries store the complete parsed measurement
    and can be reused for different station and time selections.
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
    """Return station results for a PO measurement.

    Parameters
    ----------
    source : pathlib.Path
        Original two-header PO CSV with a common model-hour clock.
    measurement : str
        Measurement label, matched case-insensitively after trimming.
    threshold : float
        Finite exceedance threshold in source units and on the source datum.
    max_gap_h : float
        Positive finite maximum supported sample spacing, in model hours.
    rate_limit : float
        Positive finite absolute slope limit in source units per hour.
    reference : str or None
        Exact reference station label. None suppresses lag calculations.
    min_reversals : int or None, optional
        Minimum number of consecutive qualifying slope sign changes, at least
        two. None disables oscillation screening.
    cache_dir : pathlib.Path or None, optional
        Cache directory, required when caching is enabled.
    cache_mode : {'off', 'auto', 'readonly', 'refresh'} or None, optional
        Cache policy. None defaults to off without a directory and auto with one.

    Returns
    -------
    list of Station
        Source-ordered station results, including rejected stations.

    Raises
    ------
    ValueError
        If the PO source or shared clock is invalid, review or cache settings
        are invalid, a required cache hit cannot be verified, or the named
        reference is absent.

    See Also
    --------
    review_po_wave_report : Perform the same review and include cache provenance.
    """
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
    """Compare stations for one PO measurement and report cache provenance.

    Parameters
    ----------
    source : pathlib.Path
        Original two-header PO CSV with a common model-hour clock.
    measurement : str
        Measurement label, matched case-insensitively after trimming.
    threshold : float
        Finite exceedance threshold in source units and on the source datum.
    max_gap_h : float
        Positive finite maximum supported sample spacing, in model hours.
    rate_limit : float
        Positive finite absolute slope limit in source units per hour.
    reference : str or None
        Exact reference station label. None suppresses lag calculations.
    min_reversals : int or None, optional
        Minimum number of consecutive qualifying slope sign changes, at least
        two. None disables oscillation screening.
    cache_dir : pathlib.Path or None, optional
        Cache directory, required when caching is enabled.
    cache_mode : {'off', 'auto', 'readonly', 'refresh'} or None, optional
        Cache policy. None defaults to off without a directory and auto with one.

    Returns
    -------
    WaveReview
        Source-ordered station results and a receipt when caching is enabled.

    Raises
    ------
    ValueError
        If the PO source or shared clock is invalid, review or cache settings
        are invalid, a required cache hit cannot be verified, or the named
        reference is absent.

    See Also
    --------
    review_loaded_po_wave : Review already parsed observations.

    Notes
    -----
    Each station is compared on the same model clock. Signed lags are station
    time minus reference time in hours. Missing ordinates reject the affected
    station only. An invalid reference leaves all lags unavailable. Timing,
    review flags and lags are recomputed on every call, including cache hits.
    Lags compare the first exceedance or a unique interior observed peak. Review
    multi-wave alignment before interpreting them as travel times, since
    separate exceedance events are not matched.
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
    """Recompute station diagnostics from existing observations.

    Parameters
    ----------
    measurement : POWaveMeasurement
        Loaded station observations aligned on a common model-hour clock, with
        source units and datum already established.
    threshold : float
        Finite exceedance threshold in source units and on the source datum.
    max_gap_h : float
        Positive finite maximum supported sample spacing, in model hours.
    rate_limit : float
        Positive finite absolute slope limit in source units per hour.
    reference : str or None
        Exact reference station label. None suppresses lag calculations.
    min_reversals : int or None, optional
        Minimum number of consecutive qualifying slope sign changes, at least
        two. None disables oscillation screening.

    Returns
    -------
    WaveReview
        Source-ordered diagnostics, including rejected stations and a copy of any
        cache receipt carried by the measurement.

    Raises
    ------
    ValueError
        If review settings or the shared clock are invalid, or the named reference
        is absent.

    See Also
    --------
    load_po_wave_measurement : Read and optionally cache source observations.
    review_po_wave_report : Load observations and compute the same diagnostics.

    Notes
    -----
    No source file is read. Missing ordinates still reject individual stations.
    Lag calculations require both station and reference times. A rejected
    reference leaves all lags unavailable.
    """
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
