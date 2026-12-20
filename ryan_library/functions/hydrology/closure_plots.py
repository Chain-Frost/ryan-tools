"""Stakeholder plots consuming previously calculated closure results."""

# Matplotlib signatures retain partially typed keyword arguments; match culvert plotting.
# pyright: reportUnknownMemberType=false

from io import BytesIO
from typing import Literal

from matplotlib.axes import Axes
from matplotlib.figure import Figure
from matplotlib.patches import Patch

from .aatoc import AnnualisationResult
from .roadway_closure import ClosureAssessment

_CLOSED = "#d97706"
_OPEN = "#dbeafe"


def _shade_closures(ax: Axes, assessment: ClosureAssessment) -> None:
    for interval in assessment.result.intervals:
        if interval.duration_hours == 0:
            ax.axvline(interval.start_hours, color=_CLOSED, linewidth=1.5)
        else:
            ax.axvspan(interval.start_hours, interval.end_hours, color=_CLOSED, alpha=0.28)


def plot_closure_event(assessment: ClosureAssessment) -> Figure:
    """Hydraulic criterion with threshold/closure shading and road-state timeline."""
    fig = Figure(figsize=(9, 5), layout="constrained")
    hydraulic = fig.add_subplot(2, 1, 1)
    timeline = fig.add_subplot(2, 1, 2, sharex=hydraulic)
    if assessment.result.method == "previous":
        hydraulic.step(assessment.times_hours, assessment.criterion_values, where="post", marker=".")
    else:
        hydraulic.plot(assessment.times_hours, assessment.criterion_values, marker=".")
    hydraulic.axhline(assessment.threshold, color="black", linestyle="--", label="Closure threshold")
    _shade_closures(hydraulic, assessment)
    hydraulic.set_ylabel(f"{assessment.criterion.replace('_', ' ').title()} ({assessment.units})")
    hydraulic.legend(loc="best")
    result = assessment.result
    qualifier = " (observed lower bounds; truncated)" if result.censored else ""
    hydraulic.set_title(
        f"Total {result.total_hours:.3g} h | Longest {result.longest_hours:.3g} h | "
        f"{result.closure_count} closure periods{qualifier}"
    )
    if result.observation_start_hours < result.observation_end_hours:
        timeline.axvspan(result.observation_start_hours, result.observation_end_hours, color=_OPEN)
    else:
        timeline.axvline(result.observation_start_hours, color=_OPEN, linewidth=1.5)
    _shade_closures(timeline, assessment)
    timeline.set_ylim(0, 1)
    timeline.set_yticks([])
    timeline.set_ylabel("Road state")
    timeline.set_xlabel("Time (hours)")
    timeline.legend(
        handles=[Patch(facecolor=_OPEN, label="Open"), Patch(facecolor=_CLOSED, alpha=0.28, label="Closed")],
        loc="upper right",
    )
    if result.observation_start_hours < result.observation_end_hours:
        timeline.set_xlim(result.observation_start_hours, result.observation_end_hours)
    fig.suptitle(f"{assessment.identity.location} — {assessment.identity.scenario or 'Closure event'}")
    return fig


def plot_annualisation(result: AnnualisationResult) -> Figure:
    """Input closure-duration curve and calculated frequency-range contributions."""
    fig = Figure(figsize=(9, 7), layout="constrained")
    curve = fig.add_subplot(2, 1, 1)
    contributions = fig.add_subplot(2, 1, 2)
    probabilities = result.basis != "event_rate"
    scale = 100 if probabilities else 1
    curve.plot(
        [point.frequency * scale for point in result.input_points],
        [point.closure_hours for point in result.input_points],
        marker="o",
        linestyle="none",
    )
    curve.set_xlabel("Annual exceedance probability (%)" if probabilities else "Exceedance event rate (events/year)")
    curve.set_ylabel("Selected closure duration (h)")
    curve.set_title("Input event likelihood and closure duration")
    labels = [
        f"{part.lower_frequency:.3g}-{part.upper_frequency:.3g}\n{part.kind.replace('_', ' ')}"
        for part in result.contributions
    ]
    contributions.bar(range(len(labels)), [part.hours_per_year for part in result.contributions])
    contributions.set_xticks(range(len(labels)), labels, rotation=30, ha="right")
    contributions.set_ylabel("Contribution (h/year)")
    contributions.set_xlabel(f"Integration ranges ({result.integration_units})")
    qualifier = "" if result.complete else " — partial, tails uncovered"
    fig.suptitle(f"{result.estimate_label}: {result.integrated_hours_per_year:.3g} h/year{qualifier}")
    return fig


def figure_bytes(figure: Figure, *, image_format: Literal["png", "svg"], dpi: int = 180) -> bytes:
    """Render a static report figure in memory; never overwrite an output file."""
    if image_format not in ("png", "svg") or dpi <= 0:
        msg = "Choose PNG or SVG and a positive DPI"
        raise ValueError(msg)
    stream = BytesIO()
    figure.savefig(stream, format=image_format, dpi=dpi)
    return stream.getvalue()
