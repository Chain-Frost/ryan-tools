"""Optional discharge review of unsummarised RORB and TUFLOW peak records."""

from collections.abc import Sequence
from math import isfinite
from numbers import Real
from typing import Literal

from pandas import DataFrame

from .storm_robustness import StormPeak, StormReview, review_storms


def _label(value: object, field: str) -> str:
    if isinstance(value, str) and value and value == value.strip():
        return value
    if field == "AEP" and not isinstance(value, bool) and isinstance(value, Real) and isfinite(float(value)):
        return str(value)
    msg = f"Missing or ambiguous {field}: {value!r}"
    raise ValueError(msg)


def _number(value: object, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, Real) or not isfinite(float(value)):
        msg = f"Expected a finite number for {field}: {value!r}"
        raise ValueError(msg)
    return float(value)


def _integer(value: object, field: str) -> int:
    number = _number(value, field)
    if not number.is_integer():
        msg = f"Expected whole {field}: {value!r}"
        raise ValueError(msg)
    return int(number)


def _durations(values: tuple[int, ...]) -> str:
    return ", ".join(map(str, values))


def _records(
    review: StormReview, identity: dict[str, str], ranking: list[dict[str, object]], influence: list[dict[str, object]]
) -> None:
    winners = review.critical_durations_min
    upper = review.upper_middle_durations_min
    changed_count = len(review.changes)
    for item in review.ranked:
        run = item.representative
        ranking.append(
            {
                **identity,
                "duration_min": item.duration_min,
                "median_m3s": item.median_m3s,
                "critical_by_median": item.duration_min in winners,
                "critical_by_upper_middle": item.duration_min in upper,
                "upper_middle_run": run.run_id,
                "upper_middle_tp": run.tp,
                "upper_middle_m3s": run.peak_m3s,
                "excess_m3s": item.representative_excess_m3s,
                "minimum_m3s": item.minimum_m3s,
                "maximum_m3s": item.maximum_m3s,
                "leader_gap_m3s": review.gap_m3s,
                "leader_gap_pct": review.gap_percent,
                "changed_omissions": changed_count,
                "tested_omissions": len(review.omissions),
            }
        )
    for trial in review.omissions:
        removed = trial.removed
        influence.append(
            {
                **identity,
                "run_id": removed.run_id,
                "duration_min": removed.duration_min,
                "tp": removed.tp,
                "peak_m3s": removed.peak_m3s,
                "revised_median_m3s": trial.revised_duration_median_m3s,
                "original_winners_min": _durations(winners),
                "revised_winners_min": _durations(trial.critical_durations_min),
                "winner_set_changed": trial.critical_durations_min != winners,
            }
        )


def _tuflow_basis(value: object) -> str:
    kind = _label(value, "Type")
    if kind == "Q":
        return "Q | absolute Qmax"
    if kind in {"Flow", "Structure Flow", "Flow into Region", "Flow out of Region"}:
        return f"{kind} | AbsMax"
    msg = f"Expected a supported discharge Type, received {kind!r}"
    raise ValueError(msg)


def review_peak_ensemble(
    peaks: DataFrame, *, model: Literal["RORB", "TUFLOW"], durations_min: Sequence[int], tps: Sequence[int]
) -> dict[str, DataFrame]:
    """Build independent duration rankings and leave-one-run-out tables.

    Parameters
    ----------
    peaks
        One discharge in m³/s per run and location. RORB uses Model, Location, AEP,
        RunID, Duration (minutes), TP and PeakFlow from calculate_peak_flows.
        TUFLOW uses trim_runcode, Location, aep_text, internalName, duration_numeric
        (minutes), tp_numeric and AbsMax. Keep the discharge Type. Filter to a common plan.
    model
        RORB uses nonnegative peaks. TUFLOW keeps each discharge type distinct.
    durations_min, tps
        Independent planned minute and TP identifiers, e.g. [30, 60] and range(1, 11).

    Returns
    -------
    dict
        Two Excel-ready tables. Source event labels are preserved without conversion.
        Arithmetic medians govern the diagnostic. Upper-middle results are shown separately.

    Raises
    ------
    ValueError
        Empty, invalid, incomplete or repeated observations. Entirely absent cohorts
        must be checked against the project inventory separately.
    """
    if model == "RORB":
        columns = ["Model", "Location", "AEP", "RunID", "Duration", "TP", "PeakFlow"]
    elif model == "TUFLOW":
        columns = [
            "trim_runcode",
            "Location",
            "aep_text",
            "internalName",
            "duration_numeric",
            "tp_numeric",
            "AbsMax",
            "Type",
        ]
    else:
        msg = "Choose RORB or TUFLOW"
        raise ValueError(msg)
    if peaks.empty or not peaks.columns.is_unique or not set(columns).issubset(peaks.columns):
        msg = f"Expected nonempty {model} peaks with unique columns including {columns}"
        raise ValueError(msg)
    groups: dict[tuple[str, str, str, str], list[StormPeak]] = {}
    for row in peaks[columns].itertuples(index=False, name=None):
        basis = "PeakFlow" if model == "RORB" else _tuflow_basis(row[7])
        key = (_label(row[0], columns[0]), _label(row[1], columns[1]), _label(row[2], columns[2]), basis)
        groups.setdefault(key, []).append(
            StormPeak(
                repr(key),
                _label(row[3], columns[3]),
                _integer(row[4], columns[4]),
                _integer(row[5], columns[5]),
                _number(row[6], columns[6]),
            )
        )
    ranking: list[dict[str, object]] = []
    influence: list[dict[str, object]] = []
    for key, records in sorted(groups.items()):
        try:
            review = review_storms(records, durations_min=durations_min, tps=tps)
        except ValueError as error:
            msg = f"{model} {key}: {error}"
            raise ValueError(msg) from error
        identity = {
            "model": model,
            "scenario": key[0],
            "location": key[1],
            "event_label": key[2],
            "peak_basis": key[3],
        }
        _records(review, identity, ranking, influence)
    return {"Duration review": DataFrame(ranking, dtype=object), "Single omissions": DataFrame(influence, dtype=object)}
