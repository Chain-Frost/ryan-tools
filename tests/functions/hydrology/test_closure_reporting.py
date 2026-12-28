"""Reporting uses calculated intervals and frequency contributions."""

import json

from ryan_library.functions.hydrology.aatoc import FrequencyDuration, annualise_closure
from ryan_library.functions.hydrology.closure_plots import figure_bytes, plot_annualisation, plot_closure_event
from ryan_library.functions.hydrology.closure_reporting import annualisation_records, closure_records, report_json
from ryan_library.functions.hydrology.roadway_closure import (
    EventIdentity,
    HydraulicSeries,
    TrafficabilityPolicy,
    assess_trafficability,
)


def test_event_report_and_static_figures() -> None:
    series = HydraulicSeries(EventIdentity("fixture", "Road"), (0, 1, 2, 3), discharge=(0, 2, 0, 2))
    assessment = assess_trafficability(series, TrafficabilityPolicy("discharge", 1, "test"), max_gap_hours=1)
    decoded = json.loads(report_json(closure_records(assessment)))
    assert decoded["summary"]["total_hours"] == 1.5
    assert decoded["summary"]["longest_hours"] == 1
    assert decoded["summary"]["closure_count"] == 2
    assert decoded["summary"]["final_reopening_hours"] is None
    assert decoded["intervals"][1]["end_censored"] is True
    figure = plot_closure_event(assessment)
    assert len(figure.axes) == 2
    assert len(figure.axes[0].patches) == 2
    assert figure_bytes(figure, image_format="png").startswith(b"\x89PNG")
    assert b"<svg" in figure_bytes(figure, image_format="svg")


def test_annualisation_report_and_partial_plot() -> None:
    result = annualise_closure(
        [FrequencyDuration(0.1, 4, "a"), FrequencyDuration(0.3, 2, "b")],
        basis="event_rate",
        rare_tail_hours=None,
        frequent_zero_cutoff=None,
        method_provenance="observed only",
    )
    decoded = json.loads(report_json(annualisation_records(result)))
    assert decoded["summary"]["complete"] is False
    assert decoded["summary"]["integrated_hours_per_year"] == result.integrated_hours_per_year
    assert decoded["contributions"][0]["hours_per_year"] == result.contributions[0].hours_per_year
    figure = plot_annualisation(result)
    assert len(figure.axes[1].patches) == 1
    assert figure_bytes(figure, image_format="png").startswith(b"\x89PNG")
