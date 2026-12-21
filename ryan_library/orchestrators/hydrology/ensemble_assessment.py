"""Opt-in project checks for RORB hydrographs and TUFLOW peak report inputs."""

from collections.abc import Sequence
from dataclasses import dataclass, fields
from pathlib import Path
from typing import Literal

import numpy as np
import pandas as pd

from ...functions.engineering_review import criteria_table, write_review_workbook
from ...functions.hydrology.ensemble_review import review_peak_ensemble
from ...functions.project_criteria import Criterion, Observation, assess_project
from ...functions.report_reconciliation import Entry, Finding, reconcile
from ...functions.RORB.ensemble_analysis import calculate_peak_flows, read_rorb_parquet
from ...functions.tuflow.population_review import PopulationPlan, require_population


@dataclass(frozen=True, kw_only=True)
class AssessmentPlan:
    """Expected storm population and independent optional project evidence."""

    durations_min: Sequence[int]
    tps: Sequence[int]
    criteria: Sequence[Criterion] = ()
    observations: Sequence[Observation] = ()
    extracts: tuple[Path, Path] | None = None


def _comparison(findings: list[Finding]) -> pd.DataFrame:
    rows: list[dict[str, object]] = []
    for finding in findings:
        row: dict[str, object] = {"item": finding.item, "differences": ", ".join(finding.differences) or "Match"}
        for side, entry in (("model", finding.model), ("report", finding.report)):
            for field in fields(Entry):
                if field.name != "item":
                    row[f"{side}_{field.name}"] = getattr(entry, field.name) or None if entry else None
        rows.append(row)
    return pd.DataFrame(rows, dtype=object)


def assess_peaks(
    peaks: pd.DataFrame, *, model: Literal["RORB", "TUFLOW"], plan: AssessmentPlan, output: Path
) -> dict[str, pd.DataFrame]:
    """Publish one new workbook. Return the same records for programmatic review.

    Pass the complete unsummarised run table specified by review_peak_ensemble.
    Criteria and the two independent CSV extracts are separate evidence sets.
    Invalid inputs abort before publication. Counts describe the submitted records
    only. No threshold, design duration or case inventory is inferred.
    """
    tables = review_peak_ensemble(peaks, model=model, durations_min=plan.durations_min, tps=plan.tps)
    ranks = tables["Duration review"]
    trials = tables["Single omissions"]
    summary: list[dict[str, object]] = []

    def count(check: str, observed: int, attention: int, unit: str) -> None:
        summary.append({"check": check, "population": observed, "review_count": attention, "count_unit": unit})

    count("Changed critical duration set", len(trials), int(trials["winner_set_changed"].sum()), "single omissions")
    count(
        "Different median and upper-middle flags",
        len(ranks),
        int((ranks["critical_by_median"] != ranks["critical_by_upper_middle"]).sum()),
        "duration rows",
    )
    if plan.criteria or plan.observations:
        results = assess_project(plan.criteria, plan.observations)
        cases = criteria_table(results)
        tables["Criteria"] = cases
        count("Breached criteria", len(results), sum(r.status == "fail" for r in results), "rules")
        count("Missing or unresolved evidence", len(cases), sum(len(r.unverified_cases) for r in results), "rule cases")
    if plan.extracts is not None:
        findings = reconcile(*plan.extracts)
        tables["Report comparison"] = _comparison(findings)
        count("Extract differences", len(findings), sum(bool(f.differences) for f in findings), "items")
    report = {"Review summary": pd.DataFrame(summary, dtype=object), **tables}
    write_review_workbook(output, report)
    return report


def assess_rorb(source: Path, *, plan: AssessmentPlan, output: Path) -> dict[str, pd.DataFrame]:
    """Read RORB Parquet hydrographs with Duration in minutes and Flow in m³/s.

    Require one Method and CC setting per input when supplied, plus stable RunID.
    Reject missing group fields and invalid samples before taking run maxima.
    """
    data = read_rorb_parquet(source)
    keys = ["Model", "Location", "AEP", "RunID", "Duration", "TP"]
    if not data.columns.is_unique or not {*keys, "Flow"}.issubset(data.columns):
        msg = f"RORB needs unique columns including Flow and {keys}"
        raise ValueError(msg)
    for field in ("Method", "CC"):
        if field in data and (data[field].isna().any() or len(data[field].unique()) != 1):
            msg = f"Select one explicit RORB {field} before review"
            raise ValueError(msg)
    if data[keys].isna().any().any() or data["Flow"].isna().any():
        msg = "Missing RORB grouping or flow samples"
        raise ValueError(msg)
    if not pd.api.types.is_numeric_dtype(data["Flow"]) or not np.isfinite(data["Flow"].to_numpy(dtype=float)).all():
        msg = "Expected finite RORB discharge samples"
        raise ValueError(msg)
    peaks = calculate_peak_flows(data, keys)
    return assess_peaks(peaks, model="RORB", plan=plan, output=output)


def assess_tuflow(
    paths: Sequence[Path],
    *,
    plan: AssessmentPlan,
    output: Path,
    flow_type: str = "Flow",
    population: PopulationPlan | None = None,
) -> dict[str, pd.DataFrame]:
    """Run existing peak discovery and batch checks for a single discharge type.

    Choose Q for RLL_Qmx. Other supported flow types are read from POMM.
    Empty or failed discovery never publishes a workbook.
    """
    from ..tuflow.pomm_max_items import run_peak_report_workflow

    result: dict[str, pd.DataFrame] = {}

    def export(*, aggregated_df: pd.DataFrame, **_options: object) -> None:
        selected = aggregated_df.loc[aggregated_df["Type"].eq(flow_type)]
        if population is not None:
            require_population(population, selected)
        if selected.empty:
            msg = f"No discharge records for {flow_type}"
            raise ValueError(msg)
        result.update(assess_peaks(selected, model="TUFLOW", plan=plan, output=output))

    if not paths:
        msg = "Supply TUFLOW input paths"
        raise ValueError(msg)
    run_peak_report_workflow(
        paths_to_process=paths,
        include_data_types=("RLL_Qmx" if flow_type == "Q" else "POMM",),
        use_live_dashboard=False,
        exporter=export,
    )
    if not result:
        msg = "No TUFLOW discharge records were processed"
        raise ValueError(msg)
    return result
