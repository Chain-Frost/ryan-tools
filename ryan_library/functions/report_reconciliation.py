"""Reconcile two structured engineering extracts and generate an editable review copy."""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass, fields
from io import BytesIO
from pathlib import Path


@dataclass(frozen=True)
class Entry:
    """A single printed or exported value. Preserve original decimal and unit labels."""

    item: str
    kind: str
    location: str
    scenario: str
    run_id: str
    quantity: str
    aep_pct: str
    value: str
    unit: str
    reference: str


@dataclass(frozen=True)
class Finding:
    """One record per stable item ID across the union of the two extracts."""

    item: str
    model: Entry | None
    report: Entry | None
    differences: tuple[str, ...]


_HEADER = tuple(field.name for field in fields(Entry))
_KINDS = {"peak": "Peak flows", "parameter": "Adopted parameters"}


def fixed_point_number(raw: str) -> float:
    """Validate a bounded fixed-point field from a reviewed engineering extract."""
    # Bound fixed-point inputs so distinct supported values cannot collapse to the same float.
    if not re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?", raw) or len(raw.replace(".", "").removeprefix("-")) > 15:
        msg = f"expected a fixed-point number with at most 15 digits, got {raw!r}"
        raise ValueError(msg)
    return float(raw)


def _read(path: Path) -> dict[str, Entry]:
    entries: dict[str, Entry] = {}
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        if tuple(next(reader, ())) != _HEADER:
            msg = f"{path}: expected {','.join(_HEADER)}"
            raise ValueError(msg)
        for row in reader:
            where = f"{path}:{reader.line_num}"
            if len(row) != len(_HEADER):
                msg = f"{where}: wrong column count"
                raise ValueError(msg)
            entry = _entry(row, where)
            if entry.item in entries:
                msg = f"{where}: duplicate item {entry.item}"
                raise ValueError(msg)
            if entry.kind not in _KINDS:
                msg = f"{where}: expected peak or parameter"
                raise ValueError(msg)
            try:
                fixed_point_number(entry.value)
                if (entry.kind == "peak" or entry.aep_pct) and not 0 < fixed_point_number(entry.aep_pct) <= 100:
                    msg = "expected AEP in (0, 100]"
                    raise ValueError(msg)
            except ValueError as error:
                msg = f"{where}: {error}"
                raise ValueError(msg) from error
            entries[entry.item] = entry
    if not entries:
        msg = f"{path}: empty extract"
        raise ValueError(msg)
    return entries


def _differences(model: Entry | None, report: Entry | None) -> tuple[str, ...]:
    if model is None:
        return ("missing model",)
    if report is None:
        return ("missing report",)
    changed: list[str] = []
    for name in ("kind", "location", "scenario", "run_id", "quantity", "aep_pct", "value", "unit"):
        left: str = getattr(model, name)
        right: str = getattr(report, name)
        if name in {"aep_pct", "value"} and left and right and fixed_point_number(left) == fixed_point_number(right):
            continue
        if left != right:
            changed.append(name)
    return tuple(changed)


def reconcile(model_csv: Path, report_csv: Path) -> list[Finding]:
    """Compare distinct extracts by item. Keep missing and unexpected items explicitly."""
    if model_csv.samefile(report_csv):
        msg = "independent model and report files required"
        raise ValueError(msg)
    model = _read(model_csv)
    report = _read(report_csv)
    findings: list[Finding] = []
    for item in sorted(model.keys() | report.keys()):
        left, right = model.get(item), report.get(item)
        findings.append(Finding(item, left, right, _differences(left, right)))
    return findings


def _details(entry: Entry | None) -> str:
    if entry is None:
        return "Missing"
    event = f"{entry.aep_pct}% AEP" if entry.aep_pct else "No AEP"
    return "\n".join(
        (
            f"{entry.quantity} ({entry.kind})",
            f"{entry.value} {entry.unit} · {event}",
            f"{entry.location} · {entry.scenario}",
            f"Run {entry.run_id}",
            entry.reference,
        )
    )


def write_review(findings: list[Finding], destination: Path) -> None:
    """Create an editable A4 review document at a new path. Requires python-docx."""
    from docx import Document
    from docx.shared import Cm, Pt

    if not findings or destination.suffix.lower() != ".docx":
        msg = "expected findings and a .docx destination"
        raise ValueError(msg)
    document = Document()
    section = document.sections[0]
    section.page_width, section.page_height = Cm(21), Cm(29.7)
    section.left_margin = section.right_margin = Cm(2.5)
    document.add_heading("Model and report comparison", level=0)
    count = sum(bool(row.differences) for row in findings)
    document.add_paragraph(f"{count} of {len(findings)} items require review. Matches cover supplied fields only.")
    document.add_paragraph("Check source references independently. No unit conversion or rounding allowance applied.")
    for kind, title in _KINDS.items():
        rows = [row for row in findings if (entry := row.model or row.report) is not None and entry.kind == kind]
        if not rows:
            continue
        document.add_paragraph(title, style="Caption")
        table = document.add_table(rows=0, cols=4)
        table.style = "Table Grid"
        table.autofit = False
        widths = (2.2, 5.2, 5.2, 3.4)
        for column, width in zip(table.columns, widths, strict=True):
            column.width = Cm(width)
        lines = [("Item", "Model export", "Report extract", "Differences")]
        lines.extend(
            (row.item, _details(row.model), _details(row.report), ", ".join(row.differences) or "Match") for row in rows
        )
        for index, line in enumerate(lines):
            for cell, value, width in zip(table.add_row().cells, line, widths, strict=True):
                cell.width = Cm(width)
                paragraph = cell.paragraphs[0]
                paragraph.paragraph_format.space_after = Pt(3)
                run = paragraph.add_run(value)
                run.bold = index == 0
                run.font.size = Pt(9)
    buffer = BytesIO()
    document.save(buffer)
    with destination.open("xb") as output:
        output.write(buffer.getvalue())


def _entry(row: list[str], where: str) -> Entry:
    for name, raw in zip(_HEADER, row, strict=True):
        if name == "aep_pct" and not raw:
            continue
        if not raw or raw != raw.strip() or not raw.isprintable():
            msg = f"{where}: invalid {name}"
            raise ValueError(msg)
    entry = Entry(*row)
    return entry
