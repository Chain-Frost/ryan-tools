"""Export optional storm and project checks without changing existing model reports."""

from collections.abc import Mapping, Sequence
from importlib import import_module
from itertools import chain
from math import isclose
from pathlib import Path
from typing import Any

from pandas import DataFrame

from ..classes.column_definitions import ColumnDefinition, ColumnMetadataRegistry
from .dependency_revisions import RevisionReview as DependencyReview
from .excel_export import ExcelExporter, WorkbookOptions
from .project_criteria import Assessment
from .result_revisions import RevisionReview as ResultReview

_FIELDS = {
    "frequent_run": "Run with the larger AEP in an adjacent pair.",
    "rare_run": "Run with the smaller AEP in an adjacent pair.",
    "frequent_aep_pct": "More frequent annual exceedance probability in percent.",
    "rare_aep_pct": "Rarer annual exceedance probability in percent.",
    "frequent_peak": "AbsMax for the more frequent run, in result units.",
    "rare_peak": "AbsMax for the rarer run, in result units.",
    "peak_change": "Rarer minus more frequent AbsMax, in result units.",
    "event_order": "Increase, exact tie or reversal. Investigate reversals before adoption.",
    "exit_code": "Exit status recorded for the selected launch.",
    "expected_sha256": "SHA-256 from the independent production receipt.",
    "plan_ref": "Approved plan identifier covering model revision, run IDs and scope.",
    "review_status": "Matched covers only the checks on this row. Hold requires review. Superseded is historical.",
    "attempt_ref": "Launch identifier within the reviewed plan.",
    "producer": "Launch identifier from the independent result receipt.",
    "project": "Project name or reviewed project file.",
    "selected_attempt": "Highest launch sequence for the run, including failed retries.",
    "clock_h": "Verified final wall clock from the TLF in hours.",
    "baseline_attempt": "Reference attempt for the timing comparison.",
    "change_pct": "Clock change relative to baseline in percent. Positive means slower.",
    "master_snapshot": "Reviewed immutable master workbook revision.",
    "master_row": "Row identifier in the frozen master snapshot.",
    "append_outcome": "Reported master workbook append result.",
    "solver_build": "Solver version from the launch record.",
    "host": "Execution host.",
    "execution_profile": "Reviewed processor allocation and concurrency.",
    "workload_ref": "Reviewed workload and comparison basis.",
    "exception_id": "Stable exception identifier across decisions.",
    "category": "Project exception class.",
    "category_set_ref": "Approved category list revision.",
    "impact": "Recorded impact on the reviewed outputs.",
    "action": "Follow-up action.",
    "owner": "Responsible reviewer or engineer.",
    "due_date": "Recorded action due date.",
    "state": "Recorded exception state.",
    "decision_ref": "Evidence authorising the disposition.",
    "reviewer": "Person recording the review decision.",
    "review_date": "Decision date in ISO format.",
    "layer_id": "Persistent QGIS layer ID or scheduled standalone identifier.",
    "component": "Expected table or raster band.",
    "expected_epsg": "Required horizontal CRS identifier.",
    "observed_epsg": "Horizontal CRS from the datasource.",
    "grid_row": "Zero-based grid row from the top.",
    "grid_column": "Zero-based grid column from the left.",
    "expected_rise_m": "Independent signed proposed minus existing level in metres. Blank means NoData.",
    "rise_m": "Sampled signed level change in metres. Blank means NoData.",
    "tolerance_m": "Approved absolute tolerance in metres.",
    "expected_code": "Expected validity change. Positive 99 proposed only, negative 99 existing only.",
    "transition": "Sampled validity code. Blank means NoData.",
    "mask_file": "Binary extent raster.",
    "polygon_file": "Corresponding extent polygon dataset.",
    "base_terrain": "Base terrain grid with elevations in metres.",
    "revised_terrain": "Revised terrain grid with elevations in metres.",
    "base_depth": "Base raw depth grid in metres.",
    "revised_depth": "Revised raw depth grid in metres.",
    "horizontal_crs": "Common projected coordinate system.",
    "vertical_datum": "Shared terrain datum declared by the datasets.",
    "cell_area_m2": "Projected area of one cell in square metres.",
    "terrain_change": "Cut, unchanged, fill or the available terrain coverage.",
    "base_state": "Base depth state at the stated cutoff.",
    "revised_state": "Revised depth state at the stated cutoff.",
    "extent_change": "Paired raw depth transition. Either depth missing gives unknown.",
    "cell_count": "Number of cells in the observed class combination.",
    "area_m2": "Projected area of this class combination in square metres.",
    "signed_volume_m3": "Revised minus base elevation times cell area, summed over paired cells. Negative is cut.",
    "cutoff_m": "Inclusive depth threshold in metres.",
    "sieved": "Whether the reviewer specified a filtered mask.",
    "raw_cells": "Valid cells meeting the depth threshold.",
    "flooded_cells": "Cells marked 1 in the extent.",
    "invalid_cells": "Invalid mask values or flooded cells with unknown coverage.",
    "changed_cells": "Differences from the unsieved threshold.",
    "polygon_mismatches": "Cell centre differences between polygons and final mask.",
    "raw_m2": "Unsieved area in square metres.",
    "final_m2": "Final mask area in square metres.",
    "polygon_m2": "Total polygon area in square metres.",
    "expected_area_m2": "Independently expected final area in square metres.",
    "tolerance_m2": "Absolute area tolerance in square metres.",
    "revision": "Revision identifier supplied by the reviewer.",
    "side": "Previous or current revision.",
    "logical_run": "Stable scenario, event and variant identifier across revisions.",
    "dependency": "Reviewed dependency role within this logical run.",
    "locator": "Reviewed source label. May include layer or occurrence.",
    "sha256": "Supplied SHA-256 digest of the reviewed source. Blank when unknown.",
    "active": "Reviewed declaration only. Blank if unknown. Does not prove use.",
    "evidence_ref": "Reference to the independent review ledger.",
    "gaps": "Unresolved evidence across the pair, including missing or unplanned roles.",
    "coverage": "Presence against the expected item roster for this side. Unchecked without a roster.",
    "mapping": "Link availability on this side. One row per deliverable or one placeholder.",
    "deliverable": "Table, figure or other reference in this revision.",
    "result_run": "Physical run ID from the result extract.",
    "result_kind": "Peak or parameter as supplied.",
    "result_location": "Location from the reviewed extract.",
    "result_scenario": "Scenario from the reviewed extract.",
    "result_quantity": "Quantity from the reviewed extract.",
    "result_aep_pct": "Annual exceedance probability in percent when applicable.",
    "result_value": "Original result text. No rounding or unit conversion.",
    "result_unit": "Unit as supplied in this revision.",
    "result_reference": "Original extract evidence reference.",
    "check": "Review performed. Absent checks were not requested.",
    "population": "Number examined in the stated unit.",
    "review_count": "Records meeting this review condition. Counts may overlap.",
    "count_unit": "Population unit for this row.",
    "item": "Stable identifier joining two independent extracts.",
    "differences": "Changed fields or absent side. Match applies only to supplied fields.",
    **{
        f"{side}_{key}": f"{side.title()} extract: {description}"
        for side in ("model", "report")
        for key, description in {
            "kind": "peak or adopted parameter",
            "location": "reporting point",
            "scenario": "case label",
            "run_id": "source run",
            "quantity": "quantity name",
            "aep_pct": "annual exceedance probability in percent where supplied",
            "value": "original text without rounding",
            "unit": "original unit without conversion",
            "reference": "source pointer",
        }.items()
    },
    "model": "Source modelling system.",
    "scenario": "RORB model or TUFLOW trimmed run code.",
    "location": "Source reporting point.",
    "event_label": "Original frequency label without probability conversion.",
    "peak_basis": "PeakFlow, POMM absolute extremum by flow type, or RLL magnitude of signed Qmax.",
    "duration_min": "Storm duration in minutes.",
    "median_m3s": "Arithmetic median discharge in m³/s.",
    "critical_by_median": "Highest arithmetic median, including exact ties.",
    "critical_by_upper_middle": "Highest actual upper-middle peak, including exact ties.",
    "upper_middle_run": "Run ID at the upper-middle position, breaking equal peaks by numeric TP.",
    "upper_middle_tp": "Temporal pattern ID for the representative run.",
    "upper_middle_m3s": "Actual upper-middle discharge in m³/s.",
    "excess_m3s": "Representative peak less arithmetic median in m³/s.",
    "minimum_m3s": "Smallest peak at this duration in m³/s.",
    "maximum_m3s": "Largest peak at this duration in m³/s.",
    "leader_gap_m3s": "Highest minus second highest duration median in m³/s.",
    "leader_gap_pct": "Gap as percent of highest median. Blank if the highest median is zero.",
    "changed_omissions": "Number of single omissions that change the set of winning durations.",
    "tested_omissions": "Number of single omissions examined across this cohort.",
    "run_id": "Source run omitted in this trial only.",
    "tp": "Temporal pattern ID within this duration.",
    "peak_m3s": "Omitted peak in m³/s.",
    "revised_median_m3s": "Remaining median at the affected duration in m³/s.",
    "original_winners_min": "All durations with the highest arithmetic median before omission, in minutes.",
    "revised_winners_min": "All durations with the highest arithmetic median after omission, in minutes.",
    "winner_set_changed": "True for any winner gained or lost, including ties.",
    "rule_id": "Unique project criterion identifier.",
    "clause": "Source document and clause supplied by the reviewer.",
    "asset": "Asset or receptor identifier.",
    "metric": "Scalar assessed without unit conversion.",
    "unit": "Common unit of the observation and limit.",
    "operator": "Exact comparison against the supplied limit.",
    "limit": "Adopted limit, in the stated unit.",
    "case": "Planned case identifier.",
    "value": "Observed scalar. Blank for unresolved or missing results.",
    "source": "Evidence reference supplied with the observation.",
    "case_status": "Case result against this rule.",
    "reason": "Reason for the individual case or evidence check.",
    "rule_status": "Overall status. Known breaches take priority over gaps.",
    "governing": "Extreme case, including ties. Blank if evidence is incomplete.",
}


def criteria_table(assessments: Sequence[Assessment]) -> DataFrame:
    """Retain every planned case, its evidence and its condition in the reviewed schedule."""
    rows: list[dict[str, object]] = []
    for result in assessments:
        rule = result.criterion
        for check in result.checks:
            observation = check.observation
            rows.append(
                {
                    "rule_id": rule.rule_id,
                    "clause": rule.clause,
                    "asset": rule.asset,
                    "metric": rule.metric,
                    "unit": rule.unit,
                    "operator": rule.operator,
                    "limit": rule.limit,
                    "case": check.case,
                    "value": observation.value if observation else None,
                    "source": observation.source if observation else None,
                    "case_status": check.status,
                    "reason": check.reason,
                    "rule_status": result.status,
                    "governing": None if result.unverified_cases else check.case in result.governing_cases,
                }
            )
    if not rows:
        msg = "Expected at least one assessed criterion"
        raise ValueError(msg)
    return DataFrame(rows, dtype=object)


def _matches(actual: object, expected: object) -> bool:
    if isinstance(expected, bool):
        return actual is expected
    if isinstance(expected, float | int):
        return (
            isinstance(actual, int | float)
            and not isinstance(actual, bool)
            and isclose(actual, expected, rel_tol=1e-14)
        )
    return actual == expected


def _verify(path: Path, tables: Mapping[str, DataFrame]) -> None:
    book = import_module("openpyxl").load_workbook(path, read_only=True, data_only=False)
    try:
        for name, frame in tables.items():
            records = chain([tuple(frame.columns)], frame.itertuples(index=False, name=None))
            for saved, expected in zip(book[name].iter_rows(), records, strict=True):
                for cell, value in zip(saved, expected, strict=True):
                    if cell.data_type in ("e", "f") or not _matches(cell.value, value):
                        msg = f"Workbook differs from source in {name}"
                        raise ValueError(msg)
    finally:
        book.close()


def _format(book: Any) -> None:
    for sheet in book:
        sheet.freeze_panes = "C2"
        sheet.auto_filter.ref = sheet.dimensions


def write_review_workbook(path: Path, tables: Mapping[str, DataFrame]) -> None:
    """Publish a new verified XLSX with registered review columns."""
    if path.suffix.lower() != ".xlsx" or not tables:
        msg = "Supply review tables and a new XLSX path"
        raise ValueError(msg)
    for name, frame in tables.items():
        if frame.empty or not frame.columns.is_unique or not set(frame.columns).issubset(_FIELDS):
            msg = f"Unexpected review fields in {name}"
            raise ValueError(msg)
    definitions = {k: ColumnDefinition(k, v) for k, v in _FIELDS.items()}
    ExcelExporter().export_dataframes(
        {"review": {"sheets": list(tables), "dataframes": list(tables.values())}},
        output_directory=path.parent,
        file_name=path.name,
        include_data_dictionary=True,
        data_dictionary_metadata={
            "Purpose": "Diagnostic review only. Matched records still require engineering review."
        },
        workbook_options=WorkbookOptions(
            registry=ColumnMetadataRegistry(base_definitions=definitions),
            customise=_format,
            verify=lambda staged: _verify(staged, tables),
        ),
    )


def _dependency_table(review: DependencyReview) -> DataFrame:
    rows: list[dict[str, object]] = []
    for pair in review.rows:
        for side, revision, record in (
            ("Previous", review.baseline, pair.before),
            ("Current", review.candidate, pair.after),
        ):
            rows.append(
                {
                    "logical_run": pair.role.run,
                    "dependency": pair.role.dependency,
                    "side": side,
                    "revision": revision,
                    "differences": ", ".join(pair.changes) or None,
                    "gaps": ", ".join(pair.gaps) or None,
                    "locator": record.source if record else None,
                    "sha256": record.sha256 if record else None,
                    "active": record.active if record else None,
                    "evidence_ref": record.evidence_ref if record else None,
                }
            )
    return DataFrame(rows, dtype=object)


def _result_table(review: ResultReview) -> DataFrame:
    rows: list[dict[str, object]] = []
    observed = {pair.item: pair for pair in review.rows}
    planned = set(review.expected_items or ())
    if len(observed) != review.compared_items:
        msg = "Export requires complete result rows from compare_revisions"
        raise ValueError(msg)
    for item in sorted(planned | observed.keys()):
        pair = observed.get(item)
        for side, revision, entry, links in (
            (
                "Previous",
                review.previous_revision,
                pair.previous if pair else None,
                pair.previous_links if pair else (),
            ),
            ("Current", review.current_revision, pair.current if pair else None, pair.current_links if pair else ()),
        ):
            if review.expected_items is None:
                coverage = "Unchecked"
            elif item in planned:
                coverage = "Present" if entry else "Missing"
            else:
                coverage = "Unexpected" if entry else "Outside plan and absent"
            for link in links or (None,):
                rows.append(
                    {
                        "item": item,
                        "side": side,
                        "revision": revision,
                        "coverage": coverage,
                        "differences": (", ".join(pair.differences) or None) if pair else None,
                        "mapping": ("Mapped" if link else "Unmapped") if entry else "No record",
                        "deliverable": link,
                        "result_kind": entry.kind if entry else None,
                        "result_location": entry.location if entry else None,
                        "result_scenario": entry.scenario if entry else None,
                        "result_run": entry.run_id if entry else None,
                        "result_quantity": entry.quantity if entry else None,
                        "result_aep_pct": entry.aep_pct or None if entry else None,
                        "result_value": entry.value if entry else None,
                        "result_unit": entry.unit if entry else None,
                        "result_reference": entry.reference if entry else None,
                    }
                )
    return DataFrame(rows, dtype=object)


def revision_tables(
    *, dependencies: DependencyReview | None = None, results: ResultReview | None = None
) -> dict[str, DataFrame]:
    """Prepare independent evidence sheets for write_review_workbook without inferring causation.

    When both reviews are provided, the ordered revision labels must agree.
    Inspect coverage and mapping separately from the pairwise differences.
    """
    if dependencies is None and results is None:
        msg = "Supply at least one revision review"
        raise ValueError(msg)
    if (
        dependencies
        and results
        and (dependencies.baseline, dependencies.candidate) != (results.previous_revision, results.current_revision)
    ):
        msg = "Revision labels must agree in both reviews"
        raise ValueError(msg)
    tables: dict[str, DataFrame] = {}
    if dependencies:
        tables["Dependency revisions"] = _dependency_table(dependencies)
    if results:
        tables["Result revisions"] = _result_table(results)
    return tables
