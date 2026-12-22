"""Consolidated review workbook for a sealed regional project and its method comparisons.

Join records, not existing XLSX files. Numerical evaluation stays in the existing
batch and native workflows. A disagreeing overlap is an error, not an override.
"""

import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import asdict, replace
from importlib import import_module
from importlib.metadata import version
from itertools import groupby
from math import isfinite
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, cast

from ...functions.hydrology.event_frequency import Basis, one_in_x_from_aep
from ...functions.hydrology.regional_flow.methods import ARIS
from ...functions.hydrology.regional_flow_reporting import excel
from ...functions.hydrology.regional_flow_reporting.integration_review import review_sheets
from ...functions.hydrology.regional_flow_reporting.presentation import design_report, event_label, records
from ...functions.hydrology.regional_flow_reporting.report import (
    METHOD_LABELS,
    STATUS_LABELS,
    Cell,
    Report,
    Sheet,
    flatten,
    prepare,
    sha,
)
from ...functions.hydrology.regional_methods import method_catalogue, method_info
from .regional_batch import BatchRow, BatchSite, compare_catchments, pilbara_sites, project_rffe_points
from .regional_equation_notes import detailed_method_notes
from .regional_hydrology_workflow import digest, geometry_holds, object_value, read_json
from .regional_workbook import add_frequency_charts, comparison_tables

Record = dict[str, Cell]
Key = tuple[Cell, Cell, str, Cell]
NAME = "regional_hydrology_consolidated.xlsx"
CHARTS = "Flood Frequency Charts"
RESULTS = "Flow Results"


def _sheet(name: str, note: str, columns: tuple[str, ...], rows: Sequence[Record]) -> Sheet:
    return Sheet(name, note, columns, tuple(tuple(r.get(k) for k in columns) for r in rows))


def _key(row: Record) -> Key:
    ari = row.get("source_ari_years", row.get("ari_years"))
    if ari is not None:
        return row["catchment_id"], row["method"], "ARI_year", ari
    # Held non-ARI source events retain their original notation; external RFFE
    # points have only the supplied annual probability.
    kind = str(row.get("source_event_kind") or "annual_AEP_percent")
    return row["catchment_id"], row["method"], kind, row.get("source_event_value", row.get("aep_percent"))


def _annual_interval(value: Cell) -> float | None:
    if isinstance(value, (float, int)) and not isinstance(value, bool):
        try:
            return one_in_x_from_aep(value)
        except ValueError:
            return None
    return None


def _event_interval(row: Record) -> float | None:
    if row.get("source_trace_path") is not None:
        return None  # Held screening records can contain rejected event values and kinds.
    kind, value = row["source_event_kind"], row["source_event_value"]
    if kind == "annual_AEP_percent":
        return _annual_interval(value)
    if (
        kind == "ARI_year"
        and isinstance(value, (float, int))
        and not isinstance(value, bool)
        and isfinite(value)
        and 0 < value == int(value)
    ):
        return value
    return None


def _event(row: Record) -> str:
    kind, value = row["source_event_kind"], row["source_event_value"]
    interval = _event_interval(row)
    if interval is not None:
        return event_label(int(interval)) if kind == "ARI_year" else f"1 in {interval:g} years"
    return f"{kind}: {value}"


def _chart_point(row: Record) -> bool:
    return (
        row.get("flow_m3s") is not None
        and row.get("category") != "nearby"
        and _annual_interval(row.get("aep_percent")) is not None
    )


def _project_results(project: dict[str, Sheet]) -> dict[Key, Record]:
    joined: dict[Key, Record] = {}
    for name in ("Flows", "Held screening"):
        if name not in project:
            continue
        for row in records(project[name]):
            key = _key(row)
            if key in joined:
                msg = "Duplicate sealed project event"
                raise ValueError(msg)
            row["record_origin"] = "Sealed project" if name == "Flows" else "Held screening"
            joined[key] = row
    return joined


def _merge_batch_row(joined: dict[Key, Record], seen: set[Key], row: Record) -> None:
    key = _key(row)
    if key in seen:
        msg = "Duplicate comparison event"
        raise ValueError(msg)
    seen.add(key)
    existing = joined.get(key)
    if existing is not None:
        fringe = (
            existing.get("record_origin") == "Sealed project"
            and existing.get("status") == "UNSUITABLE_REGION"
            and existing.get("flow_m3s") is None
            and row.get("category") == "nearby"
            and row.get("flow_m3s") is not None
            and excel.same(row.get("aep_percent"), existing.get("aep_percent"))
        )
        if fringe:
            # Retain the native regional refusal and the explicitly qualified
            # fringe comparison on the same event row. Never override other holds.
            existing["flow_m3s"] = row["flow_m3s"]
        elif any(not excel.same(row.get(k), existing.get(k)) for k in ("flow_m3s", "aep_percent")):
            msg = f"Overlapping project and batch results disagree: {key}"
            raise ValueError(msg)
        existing["record_origin"] = str(existing["record_origin"]) + " + comparison batch"
    else:
        existing = {
            "catchment_id": key[0],
            "method": key[1],
            "source_ari_years": row["ari_years"],
            "aep_percent": row["aep_percent"],
            "flow_m3s": row["flow_m3s"],
            "aep_convention": row["aep_convention"],
            "status": row["status"] or row["state"],
            "reason": row["reason"],
            "warnings": row["warnings"],
            "record_origin": "Comparison batch",
        }
        joined[key] = existing
    for field in ("category", "distance_km", "region_source", "state"):
        existing[field] = row[field]
    for field in ("status", "reason", "warnings", "aep_convention", "region"):
        value = row[field]
        # Preserve distinct source statuses and provenance, not duplicate text.
        if value != existing.get(field):
            existing["batch_" + field] = value


def _merge_results(project: dict[str, Sheet], batch: dict[str, Sheet]) -> Sheet:
    joined = _project_results(project)
    seen: set[Key] = set()
    for row in records(batch["Results"]):
        _merge_batch_row(joined, seen, row)
    output: list[Record] = []
    for key, row in joined.items():
        row.setdefault("source_event_kind", key[2])
        row.setdefault("source_event_value", key[3])
        row["event"] = _event(row)
        row["method_label"] = METHOD_LABELS.get(str(key[1]), str(key[1]).replace("_", " ") or "No candidate")
        row["status_label"] = (
            "Nearby comparison only"
            if row.get("category") == "nearby" and row.get("flow_m3s") is not None
            else STATUS_LABELS.get(str(row.get("status")), row.get("status"))
        )
        output.append(row)
    # Chart references use contiguous numeric points from this authoritative table.
    output.sort(
        key=lambda r: (
            str(r["catchment_id"]),
            str(r["method"]),
            not _chart_point(r),
            str(r["source_event_kind"]),
            _event_interval(r) or 0.0,
        )
    )
    front = (
        "catchment_id",
        "event",
        "method_label",
        "flow_m3s",
        "lower_m3s",
        "upper_m3s",
        "status_label",
        "category",
        "reason",
        "warnings",
        "batch_status",
        "batch_reason",
        "aep_percent",
    )
    columns = (
        *front,
        "method",
        "source_event_kind",
        "source_event_value",
        "source_ari_years",
        "nominal_aep_percent",
        "aep_convention",
        "status",
        "source",
        "request_id",
        "source_csv_record",
        "method_family",
        "source_trace_sha256",
        "source_trace_path",
        "source_trace_record",
        "record_origin",
        "batch_region",
        "distance_km",
        "region_source",
        "state",
        "batch_warnings",
        "batch_aep_convention",
    )
    return _sheet(
        RESULTS,
        "One row per catchment, method and original event. Blank is unavailable, not zero. "
        "Expand audit columns for event basis, sealed source records and batch geography. Distinct batch statuses, reasons and warnings are listed; matching text is not repeated. Nearby peaks are comparison only and excluded from the headline summary and charts. Review only.",
        columns,
        output,
    )


def _summary(original: Sheet, results: Sheet) -> Sheet:
    native = {"FLAVELL_PILBARA_2000", "FLAVELL_PILBARA_2006", "ARR_RFFE"}
    extra = sorted({str(r["method"]) for r in records(results) if r["method"] and r["method"] not in native})
    if not extra:
        return original
    indexed = {(r["catchment_id"], r["event"], r["method"]): r for r in records(results)}
    if len(indexed) != len(results.rows):
        msg = "Ambiguous presentation event labels; inspect original event identities"
        raise ValueError(msg)
    rows = records(original)
    present = {(r["catchment_id"], r["event"]) for r in rows}
    for r in records(results):
        key = r["catchment_id"], r["event"]
        if key not in present:
            present.add(key)
            rows.append(
                {"catchment_id": key[0], "event": key[1], "summary_review": "Comparison only; see Flow Results"}
            )
    for r in rows:
        for method in extra:
            case = indexed.get((r["catchment_id"], r["event"], method))
            r["Q_method_" + method] = case["flow_m3s"] if case and case.get("category") != "nearby" else None
        if extra:
            r["summary_review"] = (
                str(r.get("summary_review") or "Review required") + "; see Flow Results for additional methods"
            )
    cols = (*original.columns[:-2], *("Q_method_" + m for m in extra), *original.columns[-2:])
    return _sheet(
        original.name,
        original.note + " Additional methods are comparison only; nearby peaks are shown separately in Flow Results.",
        cols,
        rows,
    )


def _catalogue(project: dict[str, Sheet], batch: Sheet) -> Sheet:
    rows = {r["method"]: r for r in records(batch)}
    if "Method inventory" in project:
        for inventory in records(project["Method inventory"]):
            r = rows.setdefault(inventory["method"], {"method": inventory["method"]})
            r.update(
                project_family=inventory["method_family"],
                project_status=inventory["status"],
                rainfall_basis=inventory["rainfall_basis"],
                project_reason=inventory["reason"] if inventory["reason"] != r.get("caution") else None,
            )
    cols = (*batch.columns, "project_family", "project_status", "rainfall_basis", "project_reason")
    return _sheet(
        "Method Catalogue",
        "One entry per method. Catalogue availability is not project eligibility or design approval. "
        "Project status preserves the sealed inventory. Identical qualification reasons are listed once.",
        cols,
        list(rows.values()),
    )


def _candidate_records(project: Path, outputs: dict[str, object], ids: set[str]) -> dict[str, list[dict[str, object]]]:
    """Read only the audit already sealed in the existing project output manifest."""
    name = "regional_boundary_audit.json"
    if name not in outputs:
        return {}
    if digest(project / name) != outputs[name]:
        msg = "Candidate boundary audit differs from sealed project"
        raise ValueError(msg)
    audit = read_json(project / name)
    if (
        audit.get("schema") != "regional-boundary-audit-v1"
        or audit.get("status") != "CANDIDATE_ONLY_NO_GEOGRAPHIC_ACTIVATION"
    ):
        msg = "Invalid candidate boundary audit"
        raise ValueError(msg)
    sites = object_value(audit["sites"])
    if sites.keys() != ids:
        msg = "Candidate boundary audit catchment IDs differ from project"
        raise ValueError(msg)
    result: dict[str, list[dict[str, object]]] = {}
    for cid, entries in sites.items():
        if not isinstance(entries, list):
            msg = "Invalid candidate boundary audit entries"
            raise ValueError(msg)
        result[cid] = [object_value(entry) for entry in cast(list[object], entries)]
        if any(row.get("status") != "reviewed_candidate_not_approved" for row in result[cid]):
            msg = "Candidate boundary review cannot activate methods"
            raise ValueError(msg)
    return result


def _candidate_rows(candidates: Mapping[str, list[dict[str, object]]]) -> list[Record]:
    """Report candidate overlap in the existing applicability sheet, not as a method."""
    return [
        {
            "scope": "Geographic candidate review",
            "catchment_id": cid,
            "field": "Candidate catchment overlap",
            "unit": "%",
            "actual": cast(Cell, row["overlap_percent"]),
            "check": "Not approved",
            "category": "candidate only",
            "region": cast(Cell, row["key"]),
            "region_source": f"{row['source']}; SHA-256 {row['file_sha256']}; {row['layer']} FID {row['fid']}",
            "reason": (
                f"{str(row['comparison_role']).replace('_', ' ')}; nominal relation: {row['relation']}; "
                f"overlap {float(cast(float, row['overlap_percent'])):.2f}%; "
                f"distance to region {float(cast(float, row['distance_to_region_km'])):.2f} km; "
                f"distance to edge {float(cast(float, row['distance_to_boundary_km'])):.2f} km; "
                f"trial search radius {row['nearby_km']} km (approximate projected distance). "
                f"{row['note']} Does not activate or exclude methods."
            ),
        }
        for cid, rows_ in candidates.items()
        for row in rows_
        if row["comparison_role"] != "outside_search_radius"
    ] + [
        {
            "scope": "Geographic candidate review",
            "catchment_id": cid,
            "check": "Geometry held" if not rows_ else "No candidate within radius",
            "category": "candidate only",
            "reason": "No geographic measurements for held geometry."
            if not rows_
            else "No reviewed candidate polygon intersects or falls within the trial radius; not evidence of exclusion.",
        }
        for cid, rows_ in candidates.items()
        if not rows_ or all(row["comparison_role"] == "outside_search_radius" for row in rows_)
    ]


def _candidate_reason(rows_: Sequence[dict[str, object]], region: str) -> str:
    matching = [row for row in rows_ if row["method_region"] == region]
    if matching:
        return "Reviewed candidate polygons not approved for method selection: " + "; ".join(
            f"{row['key']} {str(row['comparison_role']).replace('_', ' ')} "
            f"({float(cast(float, row['overlap_percent'])):.2f}% overlap; "
            f"{float(cast(float, row['distance_to_region_km'])):.2f} km to region)"
            for row in matching
        )
    if region in {"pilbara", "gascoyne", "arid_interior"}:
        return "ARR1987 candidate zones do not resolve individual North West/Arid Interior method regions."
    return "No approved or mapped candidate boundary for this method region; not proof of being outside."


def _selection_decisions(  # noqa: C901 - preserve explicit method disposition ordering
    sites: Sequence[BatchSite],
    batch_rows: Sequence[BatchRow],
    holds: Mapping[str, str],
    nearby_km: float,
    methods: Sequence[str] | None,
    mode: str,
    candidates: Mapping[str, list[dict[str, object]]] | None = None,
) -> list[Record]:
    """Account for every implemented method, including unassessed geography."""
    indexed: dict[tuple[str, str], list[BatchRow]] = defaultdict(list)
    for row in batch_rows:
        indexed[row.catchment_id, row.method].append(row)
    result: list[Record] = []
    for site in sites:
        cid = site.inputs.catchment_id
        regions = {r.name: r for r in site.regions}
        for method in method_catalogue():
            info = method_info(method)
            region = regions.get(info.region)
            events = indexed.get((cid, method), [])
            category = None if region is None else "applicable" if region.covers_catchment else "nearby"
            if cid in holds:
                state, reason = "Geometry held", holds[cid]
            elif region is None:
                state, reason = (
                    "Not assessed",
                    "No reviewed evidence for this method region; not proof of being outside.",
                )
                if candidates is not None and cid in candidates:
                    reason = _candidate_reason(candidates[cid], info.region)
            elif region.distance_km > nearby_km:
                state, reason = (
                    "Outside search radius",
                    f"Region is {region.distance_km:g} km from catchment; search radius {nearby_km:g} km.",
                )
            elif methods is not None and method not in methods:
                state, reason = "Not requested", "Excluded by explicit method selection."
            elif mode == "applicable" and category == "nearby":
                state, reason = "Nearby not requested", "Nearby comparison not enabled for this run."
            else:
                calculated = sum(r.flow_m3s is not None for r in events)
                blocked = len(events) - calculated
                state = (
                    "Calculated (comparison only)"
                    if calculated and not blocked
                    else "Partly calculated"
                    if calculated
                    else "Blocked"
                )
                reasons = [
                    f"1 in {r.ari_years} years: {r.error or (r.outcome.reason if r.outcome else '')}"
                    for r in events
                    if r.flow_m3s is None
                ]
                reason = f"{calculated} calculated; {blocked} blocked. " + (
                    " | ".join(reasons) if reasons else "See Flow Results for event values and warnings."
                )
                if category == "nearby":
                    reason = "Nearby comparison only; not geographically applicable. " + reason
            result.append(
                {
                    "scope": "Method selection",
                    "catchment_id": cid,
                    "method": method,
                    "field": "Geographic and input eligibility",
                    "check": state,
                    "reason": reason,
                    "category": category,
                    "region": info.region,
                    "distance_km": region.distance_km if region else None,
                    "region_source": region.source if region else None,
                }
            )
    return result


def _applicability(bounds: Sheet, checks: Sheet, decisions: Sequence[Record]) -> Sheet:
    rows = [*decisions, *(dict(r, scope="Method limit") for r in records(bounds))]
    rows.extend(dict(r, scope="Catchment check", event=event_label(int(str(r["ari_years"])))) for r in records(checks))
    columns = (
        "scope",
        "catchment_id",
        "method",
        "event",
        "ari_years",
        "event_years",
        "field",
        "unit",
        "kind",
        "minimum",
        "lower_operator",
        "maximum",
        "actual",
        "check",
        "reason",
        "category",
        "region",
        "distance_km",
        "region_source",
    )
    return _sheet(
        "Method Applicability",
        "Method selection accounts for every local method per catchment; nearby is comparison only. Method limits and attempted event checks follow. "
        "Numerical bounds alone do not establish engineering eligibility.",
        columns,
        rows,
    )


def _trace(native: Sheet, batch: Sheet) -> Sheet:
    rows = records(native)
    # Native captures a method-wide intermediate once; batch repeats it per event.
    # Match only explicit equivalent intermediate paths and equal typed values.
    index = {(r["catchment_id"], r["method"], r["json_pointer"]): r for r in rows}
    groups: dict[tuple[Cell, Cell, Cell, str, Cell], list[str]] = defaultdict(list)
    for r in records(batch):
        groups[(r["catchment_id"], r["method"], r["field"], type(r["trace_value"]).__name__, r["trace_value"])].append(
            str(r["ari_years"])
        )
    for (cid, method, field, _value_type, value), events in groups.items():
        candidate = index.get((cid, method, "/intermediate/" + str(field).replace(".", "/")))
        if candidate is not None and excel.same(candidate["value"], value):
            candidate["field"] = field
            candidate["batch_events"] = ", ".join(events)
            candidate["record_origin"] = "Sealed project + comparison batch"
        else:
            rows.append(
                {
                    "catchment_id": cid,
                    "method": method,
                    "field": field,
                    "value": value,
                    "batch_events": ", ".join(events),
                    "record_origin": "Comparison batch",
                }
            )
    for row in rows:
        row.setdefault("record_origin", "Sealed project")
    cols = (
        "catchment_id",
        "method",
        "field",
        "value",
        "batch_events",
        "record_origin",
        "source_trace_record",
        "json_pointer",
        "value_type",
    )
    return _sheet(
        "Calculation Trace",
        "Native JSON paths retained. Equal method-wide intermediates share a row with the original "
        "batch event list. Distinct fields and values remain separate.",
        cols,
        rows,
    )


def _references(native: Sheet, batch: Sheet) -> Sheet:
    rows = records(native)
    grouped: dict[Cell, dict[tuple[Cell, Cell], list[str]]] = defaultdict(lambda: defaultdict(list))
    for r in records(batch):
        grouped[r["reference"]][r["catchment_id"], r["method"]].append(
            str(r["ari_years"]) if r["ari_years"] is not None else ""
        )
    for ref, uses in grouped.items():
        text = str(ref)
        # These exact prefixes are the known shared bibliography entries.
        parent = (
            "F12"
            if text.startswith("Flavell (2012), doi:10.7158/W11-865.2012.16.1")
            else ("A87" if text.startswith("ARR1987 Vol. 1 Book IV") else None)
        )
        contexts = "; ".join(
            ", ".join(str(v) for v in (cid, method) if v is not None)
            + (" (source ARIs " + ", ".join(dict.fromkeys(e for e in events if e)) + ")" if any(events) else "")
            for (cid, method), events in uses.items()
        )
        rows.append(
            {"reference_id": parent, "reference": ref, "reference_uses": contexts, "record_origin": "Comparison batch"}
        )
    for r in rows:
        r.setdefault("record_origin", "Project bibliography")
    return _sheet(
        "References",
        "Project bibliography and distinct batch citations/evidence. Shared F12/A87 IDs link original "
        "method locators to the bibliography. Source claims and qualifications are unchanged.",
        (*native.columns, "reference", "reference_uses", "record_origin"),
        rows,
    )


def _assemble(source: Report, comparison: tuple[Sheet, ...], decisions: Sequence[Record]) -> Report:
    project = {s.name: s for s in source.sheets}
    batch = {s.name: s for s in comparison}
    result = _merge_results(project, batch)
    summary = _summary(project["Regional Flow Summary"], result)
    review = project["Review"]
    review_text = {
        "Start here": "Regional Flow Summary and Flood Frequency Charts compare results. Flow Results is the combined event audit.",
        "Missing values": "Amber blank flow cells mean unavailable, not zero. See status and reason in Flow Results.",
        "Authority": "Sealed project CSV/JSON and manifests remain authoritative for project results. Batch comparisons use the configuration recorded in Provenance; review only.",
    }
    review = replace(
        review,
        rows=(
            *((key, review_text.get(str(key), value)) for key, value in review.rows),
            ("Batch result records including RFFE points", len(batch["Results"].rows)),
            ("Unique project and batch event records", len(result.rows)),
        ),
    )
    point_rows = records(result)
    chart_rows: list[Record] = []
    for cid, group in groupby(point_rows, lambda r: r["catchment_id"]):
        entries = list(group)
        count = sum(
            r["flow_m3s"] is not None and r["aep_percent"] is not None and r.get("category") != "nearby"
            for r in entries
        )
        chart_rows.append({"catchment_id": cid, "plotted_points": count, "omitted_points": len(entries) - count})
    charts = _sheet(
        CHARTS,
        "Comparison only. Actual annual AEP axis (%), not nominal ARI labels. No interpolation. Nearby peaks omitted. "
        "Missing flows/unresolved AEP omitted. Points link directly to Flow Results.",
        ("catchment_id", "plotted_points", "omitted_points"),
        chart_rows,
    )
    catch = project["Catchments"]
    rainfall_cols = ("catchment_id", "mar_mm", "rain_12h_50ari_mm", "rain_24h_50ari_mm", "rainfall_source")
    rainfall = _sheet(
        "Rainfall Inputs",
        "Supplied native rainfall fields; not edited or substituted. Method-specific comparison "
        "rainfall quantities appear in Calculation Trace and Method Applicability.",
        rainfall_cols,
        records(catch),
    )
    catch = _sheet(
        catch.name, catch.note, tuple(k for k in catch.columns if k not in rainfall_cols[1:]), records(catch)
    )
    sheets = (
        summary,
        charts,
        review,
        *(project[n] for n in ("Optional RFFP Max",) if n in project),
        catch,
        rainfall,
        *(project[n] for n in ("Flavell 2000", "Flavell 2006") if n in project),
        detailed_method_notes(project["Method notes"]),
        _catalogue(project, batch["Method Catalogue"]),
        _applicability(batch["Method Bounds"], batch["Applicability Checks"], decisions),
        _references(project["References"], batch["References"]),
        result,
        _trace(project["Calculation Trace"], batch["Calculation Trace"]),
        project["RFFE Requests"],
        project["Provenance"],
    )
    report = replace(source, sheets=sheets)
    return replace(report, sheets=(*sheets, replace(excel.presentation_dictionary(report), name="Data Dictionary")))


def _ranges(report: Report) -> dict[str, list[tuple[str, int, int]]]:
    result = next(s for s in report.sheets if s.name == RESULTS)
    groups: dict[str, list[tuple[str, int, int]]] = defaultdict(list)
    indexed = enumerate(records(result), excel.HEADER_ROW + 1)
    for (cid, method), members in groupby(indexed, lambda t: (t[1]["catchment_id"], t[1]["method"])):
        valid = [n for n, r in members if _chart_point(r)]
        if valid:
            if valid != list(range(valid[0], valid[-1] + 1)):
                msg = "Non-contiguous chart source"
                raise ValueError(msg)
            groups[str(cid)].append((str(method), valid[0], valid[-1]))
    return groups


def _chart_columns(report: Report) -> tuple[int, int]:
    result = next(s for s in report.sheets if s.name == RESULTS)
    return result.columns.index("aep_percent") + 1, result.columns.index("flow_m3s") + 1


def _add_charts(report: Report, book: Any) -> None:
    target, source = book[CHARTS], book[RESULTS]
    xcol, ycol = _chart_columns(report)
    groups = _ranges(report)
    start_row = target.max_row + 3
    add_frequency_charts(
        target, source, groups, x_column=xcol, y_column=ycol, start_row=start_row, labels=METHOD_LABELS
    )
    if groups:
        target.print_area = f"A1:M{start_row + 28 * len(groups)}"


def _verify_charts(report: Report, path: Path) -> None:
    book = excel.dependencies().load_workbook(path, data_only=False)
    chart: Any = import_module("openpyxl.chart")
    try:
        xcol, ycol = _chart_columns(report)
        source = book[RESULTS]
        graphs = book[CHARTS]._charts  # noqa: SLF001 - openpyxl exposes loaded charts via this collection
        for graph, series in zip(graphs, _ranges(report).values(), strict=True):
            if graph.x_axis.scaling.logBase != 10:
                msg = "Invalid annual probability axis"
                raise ValueError(msg)
            for line, (_, first, last) in zip(graph.series, series, strict=True):
                x = chart.Reference(source, min_col=xcol, min_row=first, max_row=last)
                y = chart.Reference(source, min_col=ycol, min_row=first, max_row=last)
                if line.xVal.numRef.f != str(x) or line.yVal.numRef.f != str(y):
                    msg = "Chart source reference mismatch"
                    raise ValueError(msg)
    finally:
        book.close()


def _snapshot(value: object) -> object:
    """Keep invalid source numerics visible without emitting NaN or infinity as XLSX numbers."""
    if isinstance(value, float) and not isfinite(value):
        return f"Non-finite source value: {value}"
    if isinstance(value, Mapping):
        return {str(k): _snapshot(v) for k, v in cast(Mapping[object, object], value).items()}
    if isinstance(value, (tuple, list)):
        return [_snapshot(v) for v in cast(Sequence[object], value)]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def _check_shared_geometry(site: BatchSite, original: Mapping[str, str]) -> None:
    """Do not silently mix different geometry under one catchment identifier."""
    geo_fields = {
        "area_km2": "area_km2",
        "mainstream_length_km": "mainstream_length_km",
        "eas_m_per_km": "eas_m_per_km",
        "latitude_deg": "centroid_lat_deg",
        "longitude_deg": "centroid_lon_deg",
    }
    inputs = site.inputs
    values: list[Mapping[str, object]] = []
    if inputs.leinster is not None:
        values.append({k: getattr(inputs.leinster, k) for k in tuple(geo_fields)[:3]})
    if inputs.arr1987 is not None:
        values.append({k: v.value for k, v in inputs.arr1987.quantities.items()})
    if inputs.kimberley is not None:
        values.append({k: v.value for k, v in inputs.kimberley.quantities.items()})
    if inputs.wheatbelt is not None:
        values.append({k: v.value for k, v in inputs.wheatbelt.geometry.items()})
    for review in values:
        for field, source in geo_fields.items():
            value = review.get(field)
            # Invalid/missing review quantities remain for the existing method
            # screens to reject. Only valid common quantities can be compared.
            if not isinstance(value, (int, float)) or isinstance(value, bool) or not isfinite(value):
                continue
            try:
                native = float(original.get(source, ""))
            except ValueError as exc:
                msg = f"Comparison geometry absent from sealed project: {site.inputs.catchment_id}, {field}"
                raise ValueError(msg) from exc
            if not excel.same(native, value):
                msg = f"Comparison geometry differs from sealed project: {site.inputs.catchment_id}, {field}"
                raise ValueError(msg)


def _bind_sites(
    sites: Sequence[BatchSite], native_sites: Sequence[BatchSite], holds: Mapping[str, str]
) -> list[BatchSite]:
    if {s.inputs.catchment_id for s in sites} != {s.inputs.catchment_id for s in native_sites}:
        msg = "Batch catchments must match the sealed project"
        raise ValueError(msg)
    if any(s.regions for s in sites if s.inputs.catchment_id in holds):
        msg = "Held geometry cannot acquire comparison region evidence"
        raise ValueError(msg)
    original_sites = {s.inputs.catchment_id: s.inputs.pilbara_site for s in native_sites}
    bound_sites: list[BatchSite] = []
    for site in sites:
        original = original_sites[site.inputs.catchment_id]
        if site.inputs.pilbara_site is not None and site.inputs.pilbara_site != original:
            msg = "Batch native catchment inputs differ from sealed project"
            raise ValueError(msg)
        if original is None:
            msg = "Missing sealed catchment"
            raise ValueError(msg)
        pilbara = next((r for r in site.regions if r.name == "flavell_pilbara"), None)
        if pilbara is not None and pilbara.covers_catchment != (original.values.get("region") == "pilbara_typical"):
            msg = "Regional assessment disagrees with sealed Pilbara classification"
            raise ValueError(msg)
        _check_shared_geometry(site, original.values)
        bound_sites.append(replace(site, inputs=replace(site.inputs, pilbara_site=original)))
    return bound_sites


def export_consolidated(
    project: Path,
    output: Path,
    *,
    sites: Sequence[BatchSite] | None = None,
    aris: Sequence[int] = ARIS,
    methods: Sequence[str] | None = None,
    nearby_km: float = 0,
    basis: Mapping[str, Basis] | None = None,
) -> Path:
    """Generate one checked workbook from a completed project and batch comparisons.

    Output is a new directory outside the sealed project. Default sites use
    reviewed native Pilbara inputs only; other regional inputs/geographic evidence
    must be supplied explicitly as BatchSite objects. No live requests or design adoption.
    """
    if output.resolve().is_relative_to(project.resolve()) or output.exists() or output.is_symlink():
        msg = "Require a new output directory outside the sealed project"
        raise ValueError(msg)
    if not output.parent.is_dir():
        msg = "Output parent must exist"
        raise ValueError(msg)
    manifest_path = project / "integration_manifest.json"
    manifest_hash = digest(manifest_path)
    external = project_rffe_points(project)
    run, common = project / "native_run", project / "common_results.json"
    manifest_outputs = object_value(read_json(manifest_path)["outputs"])
    diagnostic = project / "diagnostic" if "diagnostic/comparison_manifest.json" in manifest_outputs else None
    if (
        diagnostic is not None
        and digest(diagnostic / "comparison_manifest.json") != manifest_outputs["diagnostic/comparison_manifest.json"]
    ):
        msg = "Diagnostic manifest differs from sealed project"
        raise ValueError(msg)

    native = prepare(run, diagnostic)
    review, review_hash = review_sheets(common, native.manifest_sha256)
    source = design_report(replace(native, sheets=(*native.sheets, *review)))
    holds = geometry_holds(run / "catchments.csv")
    native_sites = pilbara_sites(run / "catchments.csv")
    supplied = sites is not None
    if sites is None:
        sites = [
            s
            if s.inputs.pilbara_site
            and s.inputs.pilbara_site.values.get("region") == "pilbara_typical"
            and s.inputs.catchment_id not in holds
            else replace(s, regions=())
            for s in native_sites
        ]
    bound_sites = _bind_sites(sites, native_sites, holds)
    mode = "both" if supplied or methods is not None or nearby_km else "applicable"
    rows = compare_catchments(bound_sites, aris, methods=methods, nearby_km=nearby_km, mode=mode)
    batch = comparison_tables(bound_sites, rows, basis or {}, external)
    # Record the batch selection and extra reviewed inputs without repeating the
    # sealed native catchment fields already captured in Catchments.
    selection = {
        "source_aris": list(aris),
        "methods": list(methods) if methods is not None else None,
        "mode": mode,
        "nearby_km": nearby_km,
        "frequency_basis": dict(basis or {}),
        "explicit_sites": supplied,
        "sites": [asdict(replace(site, inputs=replace(site.inputs, pilbara_site=None))) for site in bound_sites],
    }
    snapshot = _snapshot(selection)
    source = replace(
        source,
        sheets=tuple(
            replace(
                s,
                rows=(
                    *s.rows,
                    ("integration_manifest.json", "/sha256", manifest_hash),
                    ("common_results.json", "/sha256", review_hash),
                    *(("comparison configuration", key, value) for key, value in flatten(snapshot)),
                ),
            )
            if s.name == "Provenance"
            else s
            for s in source.sheets
        ),
    )
    candidates = _candidate_records(project, manifest_outputs, {s.inputs.catchment_id for s in bound_sites})
    decisions = _selection_decisions(bound_sites, rows, holds, nearby_km, methods, mode, candidates)
    if candidates:
        decisions.extend(_candidate_rows(candidates))
        source = replace(
            source,
            sheets=tuple(
                replace(
                    s,
                    rows=(
                        *s.rows,
                        ("regional_boundary_audit.json", "/sha256", manifest_outputs["regional_boundary_audit.json"]),
                    ),
                )
                if s.name == "Provenance"
                else s
                for s in source.sheets
            ),
        )
    report = _assemble(source, batch, decisions)
    with TemporaryDirectory(prefix="regional-consolidated-") as temp:
        staged = Path(temp) / NAME
        excel.write_workbook(
            report,
            staged,
            customise=lambda book: _add_charts(report, book),
            verify=lambda path: _verify_charts(report, path),
        )
        if (
            prepare(run, diagnostic) != native
            or review_sheets(common, native.manifest_sha256)[1] != review_hash
            or digest(manifest_path) != manifest_hash
        ):
            msg = "Project evidence changed during export"
            raise ValueError(msg)
        data = staged.read_bytes()
        manifest = {
            "report_version": "consolidated-v1-review",
            "engineering_status": "REVIEW_ONLY_NO_DESIGN_ACCEPTANCE",
            "source_manifest_sha256": native.manifest_sha256,
            "integration_manifest_sha256": manifest_hash,
            "integration_results_sha256": review_hash,
            "source_output_hashes": native.source_hashes,
            "comparison_manifest_sha256": native.comparison_sha256,
            "source_status_counts": native.status_counts,
            "ryan_tools_version": version("ryan-tools"),
            "sheet_data_rows": {s.name: len(s.rows) for s in report.sheets},
            "outputs": {NAME: sha(data)},
            "native_excel_review": "NOT_PERFORMED",
        }
        output.mkdir(exist_ok=False)
        with (output / NAME).open("xb") as stream:
            stream.write(data)
        with (output / "report_manifest.json").open("x", encoding="utf-8") as stream:
            stream.write(json.dumps(manifest, indent=2) + "\n")
    return output / NAME
