"""Coordinate optional temporal diagnostics from one parsed measurement per PO revision."""

from dataclasses import asdict, dataclass
from pathlib import Path

from ...functions.tuflow.flood_wave import load_po_wave_measurement, review_loaded_po_wave
from ...functions.tuflow.flow_comparison import compare_wave_reviews, discharge_summary, reach_changes, similar_stations


@dataclass(frozen=True, slots=True)
class WaveOptions:
    """Use consistent event, datum and model clock. Flow diagnostics assume SI units."""

    po: Path
    measurement: str
    threshold: float
    max_gap_h: float
    rate_limit: float
    reference: str | None = None
    cache_dir: Path | None = None
    min_reversals: int | None = None
    baseline_po: Path | None = None
    end_limit_m3s: float | None = None
    reaches: tuple[tuple[str, str], ...] = ()
    peak_limit_m3s: float | None = None
    volume_limit_m3: float | None = None
    similar_within: float | None = None

    def __post_init__(self) -> None:
        if self.reaches and (self.end_limit_m3s is None or self.peak_limit_m3s is None or self.volume_limit_m3 is None):
            msg = "Reach checks require end, peak and volume limits"
            raise ValueError(msg)
        if not self.reaches and (self.peak_limit_m3s is not None or self.volume_limit_m3 is not None):
            msg = "Supply reach pairs with reach limits"
            raise ValueError(msg)


@dataclass(frozen=True, slots=True)
class WaveReport:
    """JSON-ready report and counts for process status."""

    report: dict[str, object]
    locations: int
    rejected: int
    unmatched: int


def build_wave_report(options: WaveOptions) -> WaveReport:
    """Review one PO source with optional matching baseline and declared reach checks."""
    pairs = options.reaches
    data = load_po_wave_measurement(options.po, options.measurement, cache_dir=options.cache_dir)
    review = review_loaded_po_wave(
        data,
        threshold=options.threshold,
        max_gap_h=options.max_gap_h,
        rate_limit=options.rate_limit,
        reference=options.reference,
        min_reversals=options.min_reversals,
    )
    stations = review.stations
    rejected = sum(item.error is not None for item in stations)
    report: dict[str, object] = {
        "source": str(options.po.absolute()),
        "measurement": options.measurement,
        "threshold": options.threshold,
        "max_gap_h": options.max_gap_h,
        "rate_limit": options.rate_limit,
        "reference": options.reference,
        "min_reversals": options.min_reversals,
        "cache": review.cache,
        "rejected": rejected,
        "stations": [asdict(item) for item in stations],
    }
    unmatched = 0
    if options.baseline_po is not None:
        prior = load_po_wave_measurement(options.baseline_po, options.measurement, cache_dir=options.cache_dir)
        if (prior.hours[0], prior.hours[-1]) != (data.hours[0], data.hours[-1]):
            msg = "Revision comparison requires identical start and end times"
            raise ValueError(msg)
        original = review_loaded_po_wave(
            prior,
            threshold=options.threshold,
            max_gap_h=options.max_gap_h,
            rate_limit=options.rate_limit,
            reference=None,
            min_reversals=options.min_reversals,
        )
        changes = compare_wave_reviews(original, review)
        unmatched = sum(item.peak_change is None for item in changes)
        report["revision"] = {
            "baseline": str(options.baseline_po.absolute()),
            "baseline_cache": original.cache,
            "unmatched_or_invalid": unmatched,
            "changes": [asdict(item) for item in changes],
        }
    if options.end_limit_m3s is not None:
        flows = discharge_summary(data, max_gap_h=options.max_gap_h, end_limit_m3s=options.end_limit_m3s)
        report["flow"] = {
            "end_limit_m3s": options.end_limit_m3s,
            "stations": {name: asdict(q) for name, q in flows.items()},
        }
        if pairs and options.peak_limit_m3s is not None and options.volume_limit_m3 is not None:
            reaches = reach_changes(
                flows, pairs, peak_limit_m3s=options.peak_limit_m3s, volume_limit_m3=options.volume_limit_m3
            )
            report["reaches"] = {
                "peak_limit_m3s": options.peak_limit_m3s,
                "volume_limit_m3": options.volume_limit_m3,
                "changes": [asdict(item) for item in reaches],
            }
    if options.similar_within is not None:
        report["similar"] = {
            "tolerance": options.similar_within,
            "pairs": similar_stations(data, absolute_tolerance=options.similar_within, max_gap_h=options.max_gap_h),
        }
    return WaveReport(report, len(stations), rejected, unmatched)
