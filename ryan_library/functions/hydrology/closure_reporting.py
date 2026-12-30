"""Machine-readable roadway closure and annualisation reports.

No interval or frequency calculation is repeated, and no file is mutated.
The caller can publish the returned records/bytes using the shared exporter.
"""

import json
from collections.abc import Sequence
from dataclasses import asdict

from .aatoc import AnnualisationResult
from .aatoc_selection import DurationSelection
from .roadway_closure import ClosureAssessment


def closure_summary_record(assessment: ClosureAssessment) -> dict[str, object]:
    """Summarise an event without copying the sample table.

    Parameters
    ----------
    assessment : ClosureAssessment
        Evaluated roadway event with its criterion, units and closure intervals.

    Returns
    -------
    dict
        Event identity, threshold and units, observation and closure times
        in hours, closure count and censoring status.
    """
    result = assessment.result
    return {
        **asdict(assessment.identity),
        "criterion": assessment.criterion,
        "threshold": assessment.threshold,
        "units": assessment.units,
        "policy_description": assessment.policy_description,
        "magnitude": assessment.magnitude,
        "method": result.method,
        "max_gap_hours": result.max_gap_hours,
        "observation_start_hours": result.observation_start_hours,
        "observation_end_hours": result.observation_end_hours,
        "total_hours": result.total_hours,
        "longest_hours": result.longest_hours,
        "closure_count": result.closure_count,
        "first_closure_hours": result.first_closure_hours,
        "final_reopening_hours": result.final_reopening_hours,
        "censored": result.censored,
    }


def closure_interval_records(assessment: ClosureAssessment) -> list[dict[str, object]]:
    """List individual closure periods in assessment order.

    Parameters
    ----------
    assessment : ClosureAssessment
        Evaluated roadway event with its criterion, units and closure intervals.

    Returns
    -------
    list of dict
        One-based period numbers, interval fields including censored
        endpoints and durations in hours. An open road can yield no rows.
    """
    return [
        {"period": index, **asdict(interval), "duration_hours": interval.duration_hours}
        for index, interval in enumerate(assessment.result.intervals, start=1)
    ]


def closure_records(assessment: ClosureAssessment) -> dict[str, object]:
    """Collect event, interval and sampled roadway states.

    Parameters
    ----------
    assessment : ClosureAssessment
        Evaluated roadway event with its criterion, units and closure intervals.

    Returns
    -------
    dict
        Summary, intervals and samples with time in hours, criterion values
        in assessment units and closed flags. Includes input unit records
        when supplied.
    """
    samples = [
        {"time_hours": time, "criterion_value": value, "closed": closed}
        for time, value, closed in zip(
            assessment.times_hours, assessment.criterion_values, assessment.closed, strict=True
        )
    ]
    records: dict[str, object] = {
        "summary": closure_summary_record(assessment),
        "intervals": closure_interval_records(assessment),
        "samples": samples,
    }
    if assessment.input_units:
        records["input_units"] = [asdict(unit) for unit in assessment.input_units]
    return records


def annualisation_summary_record(result: AnnualisationResult) -> dict[str, object]:
    """Summarise annual closure time and frequency coverage.

    Parameters
    ----------
    result : AnnualisationResult
        Integrated closure durations and frequency coverage assumptions.

    Returns
    -------
    dict
        Integrated hours per year, basis, tail assumptions and method
        provenance. Check completeness before using a partial estimate.
    """
    return {
        "basis": result.basis,
        "estimate_label": result.estimate_label,
        "integration_units": result.integration_units,
        "integrated_hours_per_year": result.integrated_hours_per_year,
        "complete": result.complete,
        "rare_tail_covered": result.rare_tail_covered,
        "frequent_tail_covered": result.frequent_tail_covered,
        "rare_tail_hours": result.rare_tail_hours,
        "frequent_zero_cutoff": result.frequent_zero_cutoff,
        "method_provenance": result.method_provenance,
    }


def annualisation_records(
    result: AnnualisationResult, *, selections: Sequence[DurationSelection] = ()
) -> dict[str, object]:
    """Collect frequency inputs, integral contributions and design selections.

    Parameters
    ----------
    result : AnnualisationResult
        Integrated closure durations and frequency coverage assumptions.
    selections : sequence of DurationSelection, optional
        Supporting duration choices in reporting order. These are recorded
        without recalculating the integral.

    Returns
    -------
    dict
        Annual summary in hours per year, original frequency points,
        contributions by range and the supplied design selections.
    """
    return {
        "summary": annualisation_summary_record(result),
        "input_points": [asdict(point) for point in result.input_points],
        "contributions": [asdict(part) for part in result.contributions],
        "design_selections": [asdict(selection) for selection in selections],
    }


def report_json(records: dict[str, object]) -> bytes:
    """Encode a closure or annualisation report as UTF-8 JSON.

    Parameters
    ----------
    records : dict
        JSON-compatible report fields with None for unknown crossings.

    Returns
    -------
    bytes
        Indented JSON preserving unknown values as null.

    Raises
    ------
    ValueError
        If a numeric value is infinite or NaN.
    TypeError
        If a field cannot be serialised to JSON.

    Examples
    --------
    >>> import json
    >>> json.loads(report_json({"first_closure_hours": None}))
    {'first_closure_hours': None}
    """
    return json.dumps(records, ensure_ascii=False, allow_nan=False, indent=2).encode("utf-8")
