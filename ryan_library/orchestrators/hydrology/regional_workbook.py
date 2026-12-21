"""Auditable batch comparison tables and one numeric probability chart per catchment."""

from collections.abc import Mapping, Sequence
from dataclasses import asdict, replace
from importlib import import_module
from itertools import groupby
from math import isfinite, sqrt
from pathlib import Path
from typing import Any, cast

import pandas as pd

from ...functions.excel_export import ExcelExporter, WorkbookOptions
from ...functions.hydrology.event_frequency import Basis, aep_from_ari
from ...functions.hydrology.method_reference import MethodInfo
from ...functions.hydrology.regional_flow_reporting.dictionary import dictionary_sheet
from ...functions.hydrology.regional_flow_reporting.excel import dependencies, literal, put, same
from ...functions.hydrology.regional_flow_reporting.report import Cell, Sheet
from ...functions.hydrology.regional_methods import Inputs, method_catalogue, method_info
from .regional_batch import AnnualPoint, BatchRow, BatchSite

Point = tuple[str, str, float, float]
Record = tuple[Cell, ...]
IDENTITY = ("catchment_id", "method", "ari_years")
LIMIT = ("field", "unit", "kind", "minimum", "lower_operator", "maximum")


def _actuals(site: Inputs, m: MethodInfo) -> dict[str, float]:  # noqa: C901 - retain the benchmarked workflow order
    """Recover usable quantities even when the equation was blocked."""
    data: dict[str, float] = {}

    def add(key: str, value: object) -> None:
        if type(value) in (int, float) and isinstance(value, (int, float)) and isfinite(value):
            data[key] = value

    if m.region == "flavell_pilbara" and site.pilbara_site:
        c = site.pilbara_site
        for key in (*[b.field for b in m.bounds], "centroid_lat_deg", "centroid_lon_deg"):
            try:
                add(key, c.number(key))
            except ValueError:
                continue
        if "centroid_lat_deg" in data:
            data["latitude_south_deg"] = -data["centroid_lat_deg"]
        if "centroid_lon_deg" in data:
            data["longitude_east_deg"] = data["centroid_lon_deg"]
    elif m.region == "leinster" and site.leinster:
        for key in ("area_km2", "mainstream_length_km", "eas_m_per_km"):
            add(key, getattr(site.leinster, key))
    else:
        if m.region == "flavell_wheatbelt" and site.wheatbelt:
            values = site.wheatbelt.geometry
            if site.wheatbelt.clearing and site.wheatbelt.clearing[0].unit == "%":
                add("clearing_min_percent", site.wheatbelt.clearing[0].value)
            for rain in site.wheatbelt.rainfall:
                if rain.depth.unit == "mm":
                    add(f"rain_{rain.duration_min}min_{rain.ari_years}ari_mm", rain.depth.value)
        elif m.region == "flavell_kimberley" and site.kimberley:
            values = site.kimberley.quantities
        elif m.family != "Flavell" and site.arr1987:
            values = site.arr1987.quantities
        else:
            return data
        for b in m.bounds:
            q = values.get(b.field)
            if q and q.unit == b.unit:
                add(b.field, q.value)
    a, length, s = (data.get(key) for key in ("area_km2", "mainstream_length_km", "eas_m_per_km"))
    if a and a > 0 and length:
        for field in ("shape", "shape_raw", "shape_l2_over_a"):
            add(field, length * length / a)
    if s and s > 0:
        if a:
            add("area_sqrt_eas", a * sqrt(s))
            add("area_sqrt_slope", a * sqrt(s))
        if length:
            add("length_times_eas_m", length * s)
    return data


def _convention(m: MethodInfo, basis: Mapping[str, Basis]) -> str:
    if m.identifier in basis:
        return "user " + basis[m.identifier]
    return "partial (Poisson assumption)" if m.basis == "partial" else "unresolved ARI"


def comparison_tables(  # noqa: C901 - retain the benchmarked workflow order
    cases: Sequence[BatchSite], rows: Sequence[BatchRow], basis: Mapping[str, Basis], external: Sequence[AnnualPoint]
) -> tuple[Sheet, ...]:
    """Prepare the batch tables once for standalone and consolidated reports."""
    catalogue = {key: method_info(key) for key in method_catalogue()}
    if any(key not in catalogue or value not in ("partial", "annual") for key, value in basis.items()):
        msg = "Invalid method frequency convention"
        raise ValueError(msg)
    sites = {c.inputs.catchment_id: c.inputs for c in cases}
    results: list[Record] = []
    checks: list[Record] = []
    bounds: list[Record] = []
    trace: list[Record] = []
    refs: list[Record] = []
    methods: list[Record] = []
    points: list[Point] = []
    for key, m in catalogue.items():
        methods.append(
            (key, m.region, m.family, ", ".join(map(str, m.aris)), _convention(m, basis), m.requirements, m.caution)
        )
        refs.append((None, key, None, m.source))
        for b in m.bounds:
            bounds.append(
                (
                    key,
                    ", ".join(map(str, b.events or m.aris)),
                    b.field,
                    b.unit,
                    b.kind,
                    b.minimum,
                    ">" if b.exclusive_minimum else ">=",
                    b.maximum,
                )
            )
    for row in rows:
        cid, key, y = row.catchment_id, row.method, row.ari_years
        identity = (cid, key, y)
        summary = row.summary()
        m = catalogue.get(key)
        source: Basis | None = basis.get(key)
        if source is None and m is not None:
            source = m.basis
        x = aep_from_ari(y, basis=source) if source else None
        results.append(
            (
                *identity,
                x,
                _convention(m, basis) if m else None,
                row.flow_m3s,
                *(
                    cast(Cell, summary[k])
                    for k in (
                        "category",
                        "region",
                        "distance_km",
                        "region_source",
                        "state",
                        "reason",
                        "status",
                        "warnings",
                    )
                ),
            )
        )
        if x is not None and row.flow_m3s is not None:
            points.append((cid, key, x, row.flow_m3s))
        if not m:
            continue
        result = row.outcome.result if row.outcome else None
        try:
            values = _actuals(sites[cid], m)
        except (ValueError, ArithmeticError, TypeError, AttributeError):
            values = {}
        if result:
            values.update(result.inputs)
            trace.extend((*identity, name, value) for name, value in result.inputs)
            if result.factor:
                trace.extend((*identity, "factor." + name, value) for name, value in asdict(result.factor).items())
            refs.extend((*identity, ref) for ref in result.references)
        for b in m.bounds:
            if b.events and y not in b.events:
                continue
            v = values.get(b.field)
            check = "unavailable" if v is None else "within" if b.accepts(v) else "outside"
            checks.append(
                (
                    *identity,
                    b.field,
                    b.unit,
                    b.kind,
                    b.minimum,
                    ">" if b.exclusive_minimum else ">=",
                    b.maximum,
                    v,
                    check,
                )
            )
    seen: set[tuple[str, str, float]] = set()
    for pt in external:
        cid, key, x, q = pt.catchment_id, pt.method, pt.aep_percent, pt.flow_m3s
        if (
            cid not in sites
            or key in catalogue
            or not key.strip()
            or not pt.reference.strip()
            or type(x) not in (int, float)
            or not isfinite(x)
            or not 0 < x <= 100
            or type(q) not in (int, float)
            or not isfinite(q)
            or q < 0
            or (cid, key, x) in seen
        ):
            msg = "Invalid or duplicate external annual point"
            raise ValueError(msg)
        seen.add((cid, key, x))
        results.append(
            (
                cid,
                key,
                None,
                x,
                "native annual AEP",
                q,
                None,
                None,
                None,
                None,
                "external",
                None,
                "COMPARISON_ONLY",
                None,
            )
        )
        refs.append((cid, key, None, pt.reference))
        points.append((cid, key, x, q))
    sheets = (
        Sheet(
            "Results",
            "",
            (
                *IDENTITY,
                "aep_percent",
                "aep_convention",
                "flow_m3s",
                "category",
                "region",
                "distance_km",
                "region_source",
                "state",
                "reason",
                "status",
                "warnings",
            ),
            tuple(results),
        ),
        Sheet("Plot Data", "", ("catchment_id", "method", "aep_percent", "flow_m3s"), tuple(sorted(points))),
        Sheet(
            "Method Catalogue",
            "",
            ("method", "region", "method_family", "event_years", "aep_convention", "requirements", "caution"),
            tuple(methods),
        ),
        Sheet("Method Bounds", "", ("method", "event_years", *LIMIT), tuple(bounds)),
        Sheet("Applicability Checks", "", (*IDENTITY, *LIMIT, "actual", "check"), tuple(checks)),
        Sheet("Calculation Trace", "", (*IDENTITY, "field", "trace_value"), tuple(trace)),
        Sheet("References", "", (*IDENTITY, "reference"), tuple(refs)),
    )
    return (*sheets, replace(dictionary_sheet(sheets, str), name="Data Dictionary"))


def add_frequency_charts(
    target: Any,
    data: Any,
    groups: Mapping[str, Sequence[tuple[str, int, int]]],
    *,
    x_column: int,
    y_column: int,
    start_row: int,
    labels: Mapping[str, str] | None = None,
) -> None:
    """Use the same native probability chart for either reviewed reporting workflow."""
    chart: Any = import_module("openpyxl.chart")
    for i, (cid, series) in enumerate(groups.items()):
        plot = chart.ScatterChart()
        plot.title = f"{cid} | Comparison only"
        plot.width, plot.height = 29, 13
        plot.x_axis.title = "Annual exceedance probability (%)"
        plot.x_axis.scaling.logBase = 10
        plot.x_axis.scaling.orientation = "maxMin"
        plot.x_axis.scaling.max = 100
        plot.y_axis.title = "Peak flow (m³/s)"
        plot.y_axis.scaling.min = 0
        plot.y_axis.crosses = "max"
        plot.legend.position = "b"
        for j, (method, first, last) in enumerate(series):
            x = chart.Reference(data, min_col=x_column, min_row=first, max_row=last)
            y = chart.Reference(data, min_col=y_column, min_row=first, max_row=last)
            line = chart.Series(y, x, title=(labels or {}).get(method, method))
            line.marker.symbol = ("circle", "diamond", "triangle", "square", "star", "plus", "x")[j % 7]
            line.marker.size = 7
            line.graphicalProperties.line.noFill = True
            plot.series.append(line)
        target.add_chart(plot, f"A{start_row + i * 28}")


def _charts(book: Any, points: tuple[Record, ...]) -> None:
    target = book.create_sheet("Charts", 1)
    put(
        target["A1"], "Comparison only. Unresolved ARIs and unavailable flows are omitted. See Results for conventions."
    )
    groups: dict[str, list[tuple[str, int, int]]] = {}
    first = 2
    for cid, group in groupby(points, lambda p: p[0]):
        for method, series in groupby(group, lambda p: p[1]):
            last = first + len(list(series)) - 1
            groups.setdefault(str(cid), []).append((str(method), first, last))
            first = last + 1
    add_frequency_charts(target, book["Plot Data"], groups, x_column=3, y_column=4, start_row=3)


def _verify_tables(path: Path, sheets: tuple[Sheet, ...]) -> None:
    """Check saved identifiers, blanks, values and literal types against the source records."""
    book = dependencies().load_workbook(path, read_only=True, data_only=False)
    try:
        for sheet in sheets:
            records = (sheet.columns, *sheet.rows)
            for row, expected in zip(book[sheet.name].iter_rows(), records, strict=True):
                for cell, value in zip(row, expected, strict=True):
                    if cell.data_type in ("f", "e") or not same(cell.value, value):
                        msg = f"Saved cell differs from comparison records in {sheet.name}"
                        raise ValueError(msg)
    finally:
        book.close()


def write_comparisons(
    path: Path,
    cases: Sequence[BatchSite],
    rows: Sequence[BatchRow],
    basis: Mapping[str, Basis],
    external: Sequence[AnnualPoint],
) -> None:
    """Publish a checked, non-overwriting comparison workbook via the shared exporter."""
    sheets = comparison_tables(cases, rows, basis, external)

    def customise(book: Any) -> None:
        for sheet in sheets:
            tab = book[sheet.name]
            tab.freeze_panes = "C2"
            for j, key in enumerate(sheet.columns, 1):
                cell = tab.cell(1, j)
                cell.style = "Headline 3"
                tab.column_dimensions[cell.column_letter].width = min(
                    85,
                    max(
                        len(key) + 3,
                        16,
                        *(len(str(row[j - 1])) + 2 for row in sheet.rows if isinstance(row[j - 1], str)),
                    ),
                )
            tab.auto_filter.ref = tab.dimensions
        _charts(book, sheets[1].rows)

    frames = [
        pd.DataFrame([[literal(v) for v in row] for row in sheet.rows], columns=list(sheet.columns), dtype=object)
        for sheet in sheets
    ]
    ExcelExporter().export_dataframes(
        {"comparisons": {"sheets": [sheet.name for sheet in sheets], "dataframes": frames}},
        output_directory=path.parent,
        file_name=path.name,
        auto_adjust_width=False,
        workbook_options=WorkbookOptions(customise=customise, verify=lambda staged: _verify_tables(staged, sheets)),
    )
