"""Experimental centreline stations, local section variants and comparison."""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from math import isfinite

from shapely.affinity import rotate, translate
from shapely.geometry import LineString, Point

from .po_audit import AuditSummary


@dataclass(frozen=True, slots=True)
class CentrelineStation:
    """A reporting point measured along a user-supplied centreline."""

    chainage_m: float
    point: Point


@dataclass(frozen=True, slots=True)
class SectionVariant:
    """A translated and rotated version of a supplied section at a known offset."""

    offset_m: float
    rotation_deg: float
    line: LineString


@dataclass(frozen=True, slots=True)
class ComparedSection:
    """An audited section variant and its governing-flux difference from the base."""

    variant: SectionVariant
    audit: AuditSummary
    representative_net_change_m3s: float | None
    representative_gross_change_m3s: float | None


def centreline_stations(centreline: LineString, chainages_m: Iterable[float]) -> tuple[CentrelineStation, ...]:
    """Interpolate explicit chainages from the first vertex of a simple centreline in metres."""
    if centreline.is_empty or not centreline.is_simple or not centreline.is_valid or centreline.is_closed:
        msg = "Supply a simple, valid, open centreline."
        raise ValueError(msg)
    length = centreline.length
    chainages = sorted(chainages_m)
    if (
        not isfinite(length)
        or length <= 0
        or not chainages
        or len(set(chainages)) != len(chainages)
        or any(not isfinite(ch) or not 0 <= ch <= length for ch in chainages)
    ):
        msg = "Provide unique, finite centreline chainages between zero and the line length."
        raise ValueError(msg)
    return tuple(CentrelineStation(ch, centreline.interpolate(ch)) for ch in chainages)


def nearby_transects(
    section: LineString, *, offsets_m: Iterable[float], rotations_deg: Iterable[float]
) -> tuple[SectionVariant, ...]:
    """Create bounded trial sections about the line midpoint and translate along its chord's left normal."""
    if section.is_empty or not section.is_valid or not section.is_simple or section.is_closed:
        msg = "Supply a simple, valid, open section."
        raise ValueError(msg)
    start, end = section.coords[0], section.coords[-1]
    chord = LineString([start, end]).length
    if not isfinite(chord) or not chord:
        msg = "The section endpoints must form a finite, positive-length chord."
        raise ValueError(msg)
    offsets, rotations = sorted(set(offsets_m) | {0.0}), sorted(set(rotations_deg) | {0.0})
    if len(offsets) * len(rotations) > 100 or any(not isfinite(value) for value in offsets + rotations):
        msg = "Supply finite offsets and angles producing at most 100 section variants including the base section."
        raise ValueError(msg)
    if any(abs(angle) >= 90 for angle in rotations):
        msg = "Local trial rotation angles must have magnitude less than 90 degrees."
        raise ValueError(msg)
    dx, dy = (end[0] - start[0]) / chord, (end[1] - start[1]) / chord
    pivot = section.interpolate(0.5, normalized=True)
    return tuple(
        SectionVariant(offset, angle, translate(rotate(section, angle, origin=pivot), -offset * dy, offset * dx))
        for offset in offsets
        for angle in rotations
    )


def compare_transects(
    trials: Sequence[tuple[SectionVariant, AuditSummary]],
) -> tuple[ComparedSection, ...]:
    """Rank variants by screen status, simultaneous coverage, orientation and proximity at the base governing time."""
    bases = [summary for variant, summary in trials if variant.offset_m == variant.rotation_deg == 0]
    if len(bases) != 1 or len({(variant.offset_m, variant.rotation_deg) for variant, _ in trials}) != len(trials):
        msg = "Include exactly one base section and one trial for each distinct offset and rotation."
        raise ValueError(msg)
    base = bases[0]
    times = tuple(snapshot.time_hours for snapshot in base.snapshots)
    if any(tuple(snapshot.time_hours for snapshot in audit.snapshots) != times for _, audit in trials):
        msg = "Compare transects at identical native times."
        raise ValueError(msg)
    base_snapshot = base.representative
    if base_snapshot is None:
        msg = "The base section has no adequately covered representative time."
        raise ValueError(msg)
    base_screen = base_snapshot.section
    index = times.index(base_snapshot.time_hours)
    ranked: list[tuple[tuple[int, float, float, float, float, float], ComparedSection]] = []
    statuses = {"screened": 2, "review_required": 1, "unresolved": 0}
    for variant, audit in trials:
        screen = audit.snapshots[index].section
        net = screen.net_m3s
        gross = screen.gross_m3s
        base_net = base_screen.net_m3s
        base_gross = base_screen.gross_m3s
        result = ComparedSection(
            variant,
            audit,
            net - base_net if net is not None and base_net is not None else None,
            gross - base_gross if gross is not None and base_gross is not None else None,
        )
        key = (
            statuses[audit.status],
            screen.coverage,
            screen.normal_fraction or 0.0,
            -abs(variant.offset_m),
            -abs(variant.rotation_deg),
            gross or 0.0,
        )
        ranked.append((key, result))
    return tuple(item for _, item in sorted(ranked, key=lambda pair: pair[0], reverse=True))
