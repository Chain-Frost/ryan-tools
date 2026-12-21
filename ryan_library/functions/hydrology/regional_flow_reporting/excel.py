"""Report-specific XLSX adapter with literal text, round-trip verification and no clobber."""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from dataclasses import replace
from importlib import import_module
from importlib.metadata import version
from math import isclose
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, cast
from zipfile import ZipFile

import pandas as pd

from ...excel_export import ExcelExporter, WorkbookOptions
from .presentation import NEW_COLUMNS, design_report, event_label
from .report import (
    BLOCKED_STATUSES,
    METHOD_LABELS,
    REPORT_STATUS,
    STATUS_LABELS,
    Cell,
    Report,
    Sheet,
    prepare,
    sha,
)

REPORT_VERSION = "0.1.2-review"
NAME = "regional_flow_report.xlsx"
MANIFEST = "report_manifest.json"
HEADER_ROW = 4
MAX_ROWS = 1_048_576
MAX_COLUMNS = 16_384
# Relative precision allowance for Excel's approximately 15 significant digits.
REL_TOL = 1e-14


def dependencies() -> Any:
    """Keep the optional writer outside the repository-wide dependency set."""
    try:
        return import_module("openpyxl")
    except ImportError as exc:
        msg = "XLSX export requires approved openpyxl; see the report README"
        raise ValueError(msg) from exc


def literal(value: Cell) -> Cell:
    if isinstance(value, str):
        if len(value.encode("utf-16-le")) // 2 > 32767 or re.search(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", value):
            msg = "text exceeds Excel's cell limit or contains illegal XML controls"
            raise ValueError(msg)
        return value or None
    return value


def put(cell: Any, value: Cell) -> None:
    """Do not let openpyxl infer formulas or error cells from untrusted source strings."""
    value = literal(value)
    cell.value = value
    if isinstance(value, str):
        cell.data_type = "s"


# The source keys remain stable. Only workbook headings and initial visibility change.
HEADINGS = {
    "catchment_id": "Catchment",
    "event": "Event",
    "rffe_flow_m3s": "RFFE import (m³/s)",
    "recorded_value": "Recorded value / constant",
    "reference_id": "Reference ID / location",
    "source_link": "Source URL",
    "evidence_status": "Role and evidence status",
    "location": "Page / section / equation",
    "method": "Method ID",
    "method_label": "Method",
    "summary_review": "Review",
    "source_table": "Source table",
    "flow_csv_records": "Source records",
    "source_csv_record": "CSV record",
    "source_trace_record": "Trace record",
    "source_event_kind": "Source event kind",
    "source_event_value": "Source event value",
    "source_ari_years": "Source ARI (yr)",
    "nominal_aep_percent": "Nominal AEP (%)",
    "aep_percent": "Annual AEP (%)",
    "aep_convention": "Probability basis",
    "flow_m3s": "Peak flow (m³/s)",
    "lower_m3s": "Lower bound (m³/s)",
    "upper_m3s": "Upper bound (m³/s)",
    "status": "Status code",
    "status_label": "Status",
    "reason": "Reason",
    "warnings": "Warnings",
    "source": "Reference",
    "request_id": "RFFE request ID",
    "region": "Region code",
    "region_label": "Region",
    "region_evidence": "Region evidence",
    "area_km2": "Area (km²)",
    "centroid_lat_deg": "Centroid lat (°)",
    "centroid_lon_deg": "Centroid lon (°)",
    "outlet_lat_deg": "Outlet lat (°)",
    "outlet_lon_deg": "Outlet lon (°)",
    "coordinate_crs": "Coordinate CRS",
    "mainstream_length_km": "Mainstream (km)",
    "eas_m_per_km": "EAS (m/km)",
    "slope_method": "Slope method",
    "geometry_source": "Geometry source",
    "slope_source": "Slope source",
    "mar_mm": "MAR (mm)",
    "rain_12h_50ari_mm": "12 hr, 50 yr rain (mm)",
    "rain_24h_50ari_mm": "24 hr, 50 yr rain (mm)",
    "rainfall_source": "Rainfall source",
    "comparison": "Comparison ID",
    "flow_2000_m3s": "Flavell 2000 (m³/s)",
    "flow_2006_m3s": "Flavell 2006 (m³/s)",
    "combined_flow_m3s": "RFFP max (m³/s)",
    "controlling_method": "Controller ID",
    "controller_label": "Controlling method",
    "comparison_status": "Comparison status code",
    "engineering_status": "Engineering status",
    "status_2000": "2000 status code",
    "status_2006": "2006 status code",
    "reason_2000": "2000 reason",
    "reason_2006": "2006 reason",
    "warnings_2000": "2000 warnings",
    "warnings_2006": "2006 warnings",
    "comparison_warnings": "Comparison warnings",
    "source_row_2000": "2000 source record",
    "source_row_2006": "2006 source record",
    "source_manifest_sha256": "Source manifest SHA-256",
    "source_flow_csv_sha256": "Source flows SHA-256",
    "input_sha256": "Input SHA-256",
    "json_pointer": "JSON path",
    "value_type": "Value type",
    "evidence_or_count": "Detail / count",
}


def heading(key: str) -> str:
    if key.startswith("Q_method_"):
        method = key.removeprefix("Q_method_")
        return METHOD_LABELS.get(method, method.replace("_", " ")) + " (m³/s)"
    match = re.fullmatch(r"(Q|status)_(\d+)_(source_ARI_yr|annual_AEP_pct)(?:_m3s)?", key)
    if match:
        event = event_label(int(match[2]) if match[3] == "source_ARI_yr" else 100 // int(match[2]))
        return event if match[1] == "Q" else event + " status code"
    return HEADINGS.get(key, key.replace("_", " ").capitalize())


def presentation(sheet: Sheet) -> tuple[Sheet, int]:  # noqa: C901 - retain report-specific column ordering
    """Order normal review fields first, preserving **all** original fields in the audit group."""
    keys = sheet.columns
    if sheet.name == "Flow Results":
        return sheet, 12
    if sheet.name in {"Flavell Summary", "RFFE Summary"}:
        front = ("catchment_id", "method_label", *(k for k in keys if k.startswith("Q_")), "summary_review")
    elif sheet.name == "Catchments":
        front = (
            "catchment_id",
            "region_label",
            "area_km2",
            "mainstream_length_km",
            "eas_m_per_km",
            "mar_mm",
            "rain_12h_50ari_mm",
            "rain_24h_50ari_mm",
        )
    elif sheet.name == "Flows":
        front = (
            "catchment_id",
            "method_label",
            "source_ari_years",
            "aep_percent",
            "flow_m3s",
            "lower_m3s",
            "upper_m3s",
            "status_label",
            "reason",
            "warnings",
        )
    elif sheet.name == "Optional RFFP Max":
        front = (
            "catchment_id",
            "event",
            "flow_2000_m3s",
            "flow_2006_m3s",
            "combined_flow_m3s",
            "controller_label",
            "status_label",
            "reason",
        )
    elif sheet.name == "RFFE Requests":
        front = ("catchment_id", "status_label", "reason")
    elif sheet.name in {"Flavell 2000", "Flavell 2006"}:
        return sheet, len(keys) - 2
    else:
        return sheet, len(keys)
    front = tuple(
        key
        for key in front
        if key in keys or key in {"method_label", "status_label", "controller_label", "region_label", "event"}
    )
    columns = (*front, *(key for key in keys if key not in front))
    result: list[tuple[Cell, ...]] = []
    for row in sheet.rows:
        record = dict(zip(keys, row, strict=True))
        method = record.get("method")
        status = record.get("status", record.get("comparison_status"))
        controller = record.get("controlling_method")
        region = record.get("region")
        record["method_label"] = METHOD_LABELS.get(str(method), method)
        record["status_label"] = STATUS_LABELS.get(str(status), status)
        record["controller_label"] = METHOD_LABELS.get(str(controller), controller)
        record["region_label"] = region.replace("_", " ").capitalize() if isinstance(region, str) else region
        if sheet.name == "Optional RFFP Max":
            record["event"] = event_label(int(float(str(record["source_ari_years"]))))
        result.append(tuple(record[key] for key in columns))
    note = sheet.note
    if sheet.name not in {"Flavell Summary", "RFFE Summary"}:
        note += " Expand + above the columns for full audit detail."
    return Sheet(sheet.name, note, columns, tuple(result)), len(front)


def expected_rows(sheet: Sheet) -> tuple[tuple[Cell, ...], ...]:
    return (tuple(heading(key) for key in sheet.columns), *sheet.rows)


def same(actual: Cell, expected: Cell) -> bool:
    expected = literal(expected)
    if isinstance(expected, bool):
        return isinstance(actual, bool) and actual == expected
    if isinstance(expected, (int, float)):
        return (
            isinstance(actual, (float, int))
            and not isinstance(actual, bool)
            and isclose(actual, expected, rel_tol=REL_TOL, abs_tol=0.0)
        )
    return actual == expected and (expected is not None or actual is None)


TAB_COLOURS = {
    **dict.fromkeys(("Regional Flow Summary", "Review", "Optional RFFP Max"), "24777D"),
    **dict.fromkeys(("Catchments", "Flavell 2000", "Flavell 2006", "Method notes"), "637B93"),
    **dict.fromkeys(("Method inventory", "Held screening"), "BD8737"),
    "References": "756A95",
}


def _style_workbook(report: Report, book: Any) -> None:  # noqa: C901 - preserve the reviewed presentation layout
    """Apply the reviewed layout to the shared writer's populated workbook."""
    styles: Any = import_module("openpyxl.styles")
    utils: Any = import_module("openpyxl.utils")
    book.properties.creator = "Regional Flow Reporting (experimental)"
    book.properties.title = "Regional flow comparison — engineering review required"
    for original in report.sheets:
        sheet, visible = presentation(original)
        if len(sheet.rows) + HEADER_ROW > MAX_ROWS or len(sheet.columns) > MAX_COLUMNS:
            msg = f"{sheet.name}: exceeds Excel limits; no alternate format silently substituted"
            raise ValueError(msg)
        ws = book[sheet.name]
        ws.insert_rows(1, HEADER_ROW - 1)
        ws.sheet_view.showGridLines = False
        ws.freeze_panes = "C5" if visible > 3 else "B5"
        ws.sheet_view.zoomScale = 90
        colour = TAB_COLOURS.get(sheet.name, "A4A4A4")
        ws.sheet_properties.tabColor = colour
        ws.sheet_properties.outlinePr.summaryRight = False
        ws.sheet_view.showOutlineSymbols = True
        put(ws.cell(1, 1), sheet.name)
        ws.merge_cells(start_row=1, start_column=1, end_row=1, end_column=visible)
        ws.cell(1, 1).font = styles.Font(name="Calibri", size=16, bold=True, color="FFFFFF")
        ws.cell(1, 1).fill = styles.PatternFill("solid", fgColor=colour)
        ws.row_dimensions[1].height = 30
        ws.merge_cells(start_row=2, start_column=1, end_row=2, end_column=visible)
        put(ws.cell(2, 1), sheet.note)
        ws.cell(2, 1).font = styles.Font(name="Calibri", size=10, bold=True, color="9C0006")
        ws.cell(2, 1).alignment = styles.Alignment(wrap_text=True, vertical="center")
        ws.row_dimensions[2].height = 46 if sheet.name.endswith("Summary") else 42
        ws.row_dimensions[HEADER_ROW].height = 36
        for col, label in enumerate(sheet.columns, 1):
            values = [r[col - 1] for r in sheet.rows]
            width = min(
                62,
                max(
                    14, len(heading(label)) + 2, max((min(60, len(str(v))) for v in values if v is not None), default=0)
                ),
            )
            if label.startswith("Q_method_"):
                width = 25
            elif label.startswith("Q_"):
                width = 16
            elif label == "event":
                width = 18
            elif label == "section":
                width = 25
            elif label == "symbol":
                width = 13
            elif label == "unit":
                width = 16
            elif label == "recorded_value":
                width = 20
            elif label == "description":
                width = 46
            elif label == "equation":
                width = 47
            elif label == "reference_id":
                width = 25
            elif label == "catchment_id" or label == "method_label":
                width = min(24, max(17, width))
            elif label == "summary_review":
                width = 39
            elif label.startswith("status"):
                width = max(20, min(width, 30))
            elif label in {
                "source_ari_years",
                "aep_percent",
                "area_km2",
                "mainstream_length_km",
                "eas_m_per_km",
                "mar_mm",
            }:
                width = 15
            elif label.endswith("_m3s") or label in {"rain_12h_50ari_mm", "rain_24h_50ari_mm"}:
                width = 18
            dimension = ws.column_dimensions[utils.get_column_letter(col)]
            dimension.width = width
            if col > visible:
                dimension.hidden = True
                dimension.outlineLevel = 1
        if visible < len(sheet.columns):
            ws.sheet_format.outlineLevelCol = 1
            ws.column_dimensions[utils.get_column_letter(visible)].collapsed = True
        for n, row in enumerate(expected_rows(sheet), HEADER_ROW):
            if len(row) != len(sheet.columns):
                msg = f"{sheet.name}: ragged presentation row"
                raise ValueError(msg)
            lines = 1
            for col, value in enumerate(row, 1):
                cell = ws.cell(n, col)
                if n == HEADER_ROW:
                    put(cell, value)
                cell.font = styles.Font(name="Calibri", size=10, color="243746")
                cell.alignment = styles.Alignment(vertical="center", wrap_text=True)
                label = sheet.columns[col - 1]
                if n == HEADER_ROW:
                    primary = col <= visible
                    cell.fill = styles.PatternFill("solid", fgColor=colour if primary else "D9E5ED")
                    cell.font = styles.Font(name="Calibri", size=10, bold=True, color="FFFFFF" if primary else "17324D")
                else:
                    cell.fill = styles.PatternFill("solid", fgColor="F0F4F5" if n % 2 == 0 else "FFFFFF")
                if n > HEADER_ROW and isinstance(value, float):
                    # Display readable flow precision; never round stored numbers.
                    if value != 0.0 and (abs(value) < 0.0001 or (label.endswith("_m3s") and abs(value) < 0.001)):
                        cell.number_format = "0.000000E+00"
                    elif (
                        label.startswith("Q_") or (sheet.name == "Regional Flow Summary" and label.endswith("_m3s"))
                    ) and abs(value) >= 1.0:
                        # The front table is report-ready; exact numbers stay in detail and in stored cells.
                        cell.number_format = "#,##0.0"
                    elif label.startswith("Q_") or label.endswith("_m3s"):
                        cell.number_format = "#,##0.000"
                    else:
                        cell.number_format = "General"
                elif n > HEADER_ROW and value is None and (label.startswith("Q_") or label.endswith("_m3s")):
                    cell.fill = styles.PatternFill("solid", fgColor="FFF0CF")
                elif n > HEADER_ROW and label == "summary_review" and isinstance(value, str):
                    if (
                        value.startswith("No results:")
                        or "/6 available:" in value
                        or "Extrapolated" in value
                        or (
                            sheet.name == "Regional Flow Summary"
                            and any(row[i] is None for i, key in enumerate(sheet.columns) if key.endswith("_m3s"))
                        )
                    ):
                        cell.fill = styles.PatternFill("solid", fgColor="FFF0CF")
                        cell.font = styles.Font(name="Calibri", size=10, bold=True, color="864600")
                    else:
                        cell.fill = styles.PatternFill("solid", fgColor="EAF0F4")
                elif n > HEADER_ROW and isinstance(value, str) and ("status" in label or value == REPORT_STATUS):
                    if value in {
                        "CALCULATED_REVIEW",
                        "EXTERNAL_RESULT_REVIEW",
                        "DIAGNOSTIC_REVIEW",
                        "Calculated; review",
                        "Imported; review",
                        "Diagnostic only",
                    }:
                        cell.fill = styles.PatternFill("solid", fgColor="EAF0F4")
                    elif (
                        value in BLOCKED_STATUSES
                        or value in {STATUS_LABELS.get(code, code) for code in BLOCKED_STATUSES}
                        or value == "Extrapolated; review"
                        or value.endswith("_REVIEW")
                        or value in {REPORT_STATUS, "UNAVAILABLE"}
                    ):
                        cell.fill = styles.PatternFill("solid", fgColor="FFF0CF")
                        cell.font = styles.Font(name="Calibri", size=10, bold=True, color="864600")
                if (
                    sheet.name.endswith("Summary")
                    and col <= visible
                    and n > HEADER_ROW + 1
                    and row[0] != sheet.rows[n - HEADER_ROW - 2][0]
                ):
                    cell.border = styles.Border(top=styles.Side(style="thin", color="B8CBD1"))
                if n > HEADER_ROW + 1 and "section" in sheet.columns:
                    index = sheet.columns.index("section")
                    previous = sheet.rows[n - HEADER_ROW - 2]
                    if row[index] != previous[index] or (sheet.columns[0] == "catchment_id" and row[0] != previous[0]):
                        cell.border = styles.Border(top=styles.Side(style="medium", color=colour))
                if n > HEADER_ROW and isinstance(value, str) and col <= visible:
                    width = ws.column_dimensions[utils.get_column_letter(col)].width
                    lines = max(
                        lines, sum(max(1, int(len(line) / max(1, width - 2)) + 1) for line in value.splitlines())
                    )
            if n > HEADER_ROW:
                ws.row_dimensions[n].height = min(240, max(15, lines * 13 + 3))
        ws.auto_filter.ref = (
            f"A{HEADER_ROW}:{utils.get_column_letter(len(sheet.columns))}{HEADER_ROW + len(sheet.rows)}"
        )
        ws.print_area = f"A1:{utils.get_column_letter(visible)}{HEADER_ROW + len(sheet.rows)}"
        ws.print_title_rows = f"1:{HEADER_ROW}"
        ws.sheet_properties.pageSetUpPr.fitToPage = True
        ws.page_setup.orientation = "landscape"
        ws.page_setup.fitToWidth = 1
        ws.page_setup.fitToHeight = 0


def write_workbook(
    report: Report,
    path: Path,
    *,
    customise: Callable[[Any], None] | None = None,
    verify: Callable[[Path], None] | None = None,
) -> str:
    """Use the shared verified exporter and retain the regional layout/round-trip contract."""
    if path.exists() or path.is_symlink():
        raise FileExistsError(path)
    xlsx = dependencies()
    sheets = [presentation(original)[0] for original in report.sheets]
    for sheet in sheets:
        if len(sheet.rows) + HEADER_ROW > MAX_ROWS or len(sheet.columns) > MAX_COLUMNS:
            msg = f"{sheet.name}: exceeds Excel limits; no alternate format silently substituted"
            raise ValueError(msg)
    frames = [
        pd.DataFrame(
            [[literal(value) for value in row] for row in sheet.rows], columns=list(sheet.columns), dtype=object
        )
        for sheet in sheets
    ]

    def style(book: Any) -> None:
        _style_workbook(report, book)
        if customise is not None:
            customise(book)

    def check(staged: Path) -> None:
        verify_workbook(report, staged)
        if verify is not None:
            verify(staged)

    ExcelExporter().export_dataframes(
        {"regional": {"dataframes": frames, "sheets": [sheet.name for sheet in sheets]}},
        output_directory=path.parent,
        file_name=path.name,
        auto_adjust_width=False,
        workbook_options=WorkbookOptions(
            customise=style,
            verify=check,
        ),
    )
    return str(xlsx.__version__)


def verify_workbook(report: Report, path: Path) -> None:  # noqa: C901 - preserve the reviewed validation order
    """Verify all headings and data, types, pane/filter structure, and absence of executable cells."""
    xlsx = dependencies()
    with ZipFile(path) as archive:
        if archive.testzip() is not None or any(name.startswith("xl/externalLinks/") for name in archive.namelist()):
            msg = "invalid XLSX ZIP or external links"
            raise ValueError(msg)
    book = xlsx.load_workbook(path, data_only=False, keep_links=False)
    try:
        if book.sheetnames != [s.name for s in report.sheets]:
            msg = "exported sheet names/order mismatch"
            raise ValueError(msg)
        if "Regional Flow Summary" in book.sheetnames and book.active.title != "Regional Flow Summary":
            msg = "generated report must open on Regional Flow Summary"
            raise ValueError(msg)
        for original in report.sheets:
            sheet, visible = presentation(original)
            ws = book[sheet.name]
            utils: Any = import_module("openpyxl.utils")
            if ws.sheet_state != "visible":
                msg = f"{sheet.name}: audit worksheet must remain visible"
                raise ValueError(msg)
            for col in range(1, len(sheet.columns) + 1):
                dim = ws.column_dimensions[utils.get_column_letter(col)]
                if bool(dim.hidden) != (col > visible) or dim.outlineLevel != (1 if col > visible else 0):
                    msg = f"{sheet.name}: incorrect collapsed audit columns"
                    raise ValueError(msg)
            if ws.max_row != len(sheet.rows) + HEADER_ROW or ws.max_column != len(sheet.columns):
                msg = f"{sheet.name}: exported dimensions mismatch"
                raise ValueError(msg)
            if not ws.freeze_panes or not ws.auto_filter.ref or ws.cell(2, 1).value != sheet.note:
                msg = f"{sheet.name}: missing review controls"
                raise ValueError(msg)
            for row in ws.iter_rows():
                for cell in row:
                    if cell.data_type in {"f", "e"} or getattr(cell, "hyperlink", None):
                        msg = f"{sheet.name}: unexpected formula, error or hyperlink"
                        raise ValueError(msg)
            for n, row in enumerate(expected_rows(sheet), HEADER_ROW):
                for col, expected in enumerate(row, 1):
                    cell = ws.cell(n, col)
                    actual = cast(Cell, cell.value)
                    if not same(actual, expected):
                        msg = f"{sheet.name}!{cell.coordinate}: exported value/type mismatch"
                        raise ValueError(msg)
    finally:
        book.close()


def presentation_dictionary(report: Report) -> Sheet:
    """Reuse the upstream builder for every original source sheet; describe new view-only keys locally."""
    from .dictionary import dictionary_sheet

    displayed = tuple(presentation(s)[0] for s in report.sheets)
    originals = tuple(
        replace(s, columns=tuple(k for k in s.columns if k not in NEW_COLUMNS), rows=())
        for s in displayed
        if any(k not in NEW_COLUMNS for k in s.columns)
    )
    dictionary = dictionary_sheet(originals, heading)
    original_rows = {(row[0], row[2]): row for row in dictionary.rows}
    rows: list[tuple[Cell, ...]] = []
    for sheet in displayed:
        for key in sheet.columns:
            if key in NEW_COLUMNS:
                description, value_type = NEW_COLUMNS[key]
                rows.append((sheet.name, heading(key), key, description, value_type))
            else:
                rows.append(original_rows[sheet.name, key])
    return replace(dictionary, rows=tuple(rows))


def export(
    source: Path,
    output: Path,
    comparison: Path | None = None,
    *,
    data_dictionary: bool = False,
    integration_results: Path | None = None,
) -> Path:
    """New output directory only. Manifest-last publication after successful round trip."""
    physical_output = output.resolve()
    inputs = [source.resolve(), *([comparison.resolve()] if comparison is not None else [])]
    if any(physical_output == p or p in physical_output.parents for p in inputs):
        msg = "output must be outside all source run directories"
        raise ValueError(msg)
    if output.exists() or output.is_symlink():
        raise FileExistsError(output)
    if not output.parent.is_dir():
        msg = "output parent directory must already exist"
        raise ValueError(msg)
    source_report = prepare(source, comparison)
    report = source_report
    review_hash = None
    if integration_results is not None:
        from .integration_review import review_sheets

        sheets, review_hash = review_sheets(integration_results, source_report.manifest_sha256)
        report = replace(report, sheets=(*report.sheets, *sheets))
    report = design_report(report)
    if data_dictionary:
        dictionary = presentation_dictionary(report)
        report = replace(report, sheets=(*report.sheets, dictionary))
    with TemporaryDirectory(prefix="regional-flow-report-") as temporary:
        staged = Path(temporary) / NAME
        writer_version = write_workbook(report, staged)
        data = staged.read_bytes()
        # Validate again before publication; no source updates may slip into the report.
        if prepare(source, comparison) != source_report:
            msg = "source artifacts changed during export"
            raise ValueError(msg)
        manifest = {
            "report_version": REPORT_VERSION,
            "engineering_status": REPORT_STATUS,
            "source_manifest_sha256": report.manifest_sha256,
            "source_output_hashes": report.source_hashes,
            "comparison_manifest_sha256": report.comparison_sha256,
            "source_status_counts": report.status_counts,
            "sheet_data_rows": {sheet.name: len(sheet.rows) for sheet in report.sheets},
            "writer": f"openpyxl {writer_version}",
            "roundtrip_relative_tolerance": REL_TOL,
            "outputs": {NAME: sha(data)},
            "native_excel_review": "NOT_PERFORMED",
        }
        if integration_results is not None:
            if sha(integration_results.read_bytes()) != review_hash:
                msg = "Integration results changed during export"
                raise ValueError(msg)
            manifest["integration_results_sha256"] = review_hash
        if data_dictionary:
            manifest["data_dictionary_builder"] = f"ryan-tools {version('ryan-tools')}"
        output.mkdir(exist_ok=False)
        with (output / NAME).open("xb") as stream:
            stream.write(data)
        with (output / MANIFEST).open("x", encoding="utf-8") as stream:
            stream.write(json.dumps(manifest, indent=2) + "\n")
    return output / NAME
