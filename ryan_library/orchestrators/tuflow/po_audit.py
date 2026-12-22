"""Audit ordered existing and trial PO lines from selected native XMDF snapshots."""

import csv
import json
from collections.abc import Iterable, Sequence
from dataclasses import asdict, dataclass
from math import isfinite
from pathlib import Path
from xml.etree import ElementTree as ET

import fiona
from pyproj import CRS
from shapely.geometry import LineString, mapping

from ...functions.file_publication import staged_new_output
from ...functions.tuflow.po_audit import (
    AuditCriteria,
    AuditSnapshot,
    AuditSummary,
    FlowScreen,
    SectionProbes,
    prepare_section,
    sample_section,
    summarize_section,
)
from ...functions.tuflow.po_vector_reader import open_po_vector_reader
from .po_placement import read_po_geometries
from .po_placement_config import PoAuditLayer

InputSignature = dict[Path, tuple[int, int]]
_GPKG = "po_audit.gpkg"
_LINE_LAYER = "sections"
_CSV = "po_audit_snapshots.csv"
_QML = "po_audit.qml"
_MANIFEST = "manifest.json"


@dataclass(frozen=True, slots=True)
class PoAuditSection:
    """One original input section and its audit, or the reason it could not be sampled."""

    source: PoAuditLayer
    line_id: str
    line: LineString | None
    summary: AuditSummary | None
    reason: str = ""


@dataclass(frozen=True, slots=True)
class PoAuditReport:
    """Returned audit rows and the paths to an optionally published review bundle."""

    sections: tuple[PoAuditSection, ...]
    vector_source: str | None
    vector_units: str | None
    output_directory: Path | None


def _load_sections(layers: Sequence[PoAuditLayer], crs: CRS) -> list[tuple[PoAuditLayer, str, LineString | None]]:
    sections: list[tuple[PoAuditLayer, str, LineString | None]] = []
    for layer in layers:
        found = read_po_geometries(layer.source, (layer.id_field,), crs, feature_type="Q_" if layer.native_po else None)
        sections.extend(
            (layer, label[0], geometry if isinstance(geometry, LineString) else None)
            for label, geometry in found.items()
        )
    return sections


def _style(path: Path) -> None:
    """Write a QGIS categorized line style keyed to the audit outcome."""
    root = ET.Element("qgis", {"version": "3.34.0", "styleCategories": "Symbology", "labelsEnabled": "0"})
    renderer = ET.SubElement(root, "renderer-v2", {"type": "categorizedSymbol", "attr": "status"})
    categories = ET.SubElement(renderer, "categories")
    symbols = ET.SubElement(renderer, "symbols")
    for index, (value, label, colour, width) in enumerate(
        (
            ("screened", "Screened", "33,113,181,255", "0.75"),
            ("review_required", "Review required", "214,94,0,255", "1.1"),
            ("unresolved", "Unresolved", "112,112,112,255", "1.1"),
        )
    ):
        name = str(index)
        ET.SubElement(
            categories,
            "category",
            {"value": value, "label": label, "symbol": name, "render": "true", "type": "QString"},
        )
        symbol = ET.SubElement(symbols, "symbol", {"type": "line", "name": name, "alpha": "1"})
        line = ET.SubElement(symbol, "layer", {"class": "SimpleLine", "enabled": "1", "pass": "0"})
        options = ET.SubElement(line, "Option", {"type": "Map"})
        for key, setting in (("line_color", colour), ("line_width", width), ("line_width_unit", "MM")):
            ET.SubElement(options, "Option", {"name": key, "type": "QString", "value": setting})
    with path.open("wb") as stream:
        stream.write(b'<!DOCTYPE qgis PUBLIC "http://mrcc.com/qgis.dtd" "SYSTEM">\n')
        ET.ElementTree(root).write(stream, encoding="utf-8", xml_declaration=False)


def _write_gpkg(destination: Path, crs: CRS, sections: tuple[PoAuditSection, ...]) -> None:
    fields = {
        "line_id": "str",
        "role": "str",
        "source_number": "int",
        "input_layer": "str",
        "status": "str",
        "warnings": "str",
        "reason": "str",
        "representative_h": "float",
        "screen_net_m3s": "float",
        "screen_gross_m3s": "float",
        "wet_faces": "int",
        "sign_changes": "int",
    }
    sources = list(dict.fromkeys(row.source for row in sections))
    with fiona.open(
        destination,
        mode="w",
        driver="GPKG",
        layer=_LINE_LAYER,
        schema={"geometry": "LineString", "properties": fields},
        crs_wkt=crs.to_wkt(),
    ) as output:
        for row in sections:
            summary = row.summary
            rep = summary.representative if summary is not None else None
            properties = {
                "line_id": row.line_id,
                "role": row.source.role,
                "source_number": sources.index(row.source) + 1,
                "input_layer": row.source.source.layer,
                "status": summary.status if summary else "unresolved",
                "warnings": " | ".join(summary.warnings) if summary else "",
                "reason": row.reason,
                "representative_h": rep.time_hours if rep else None,
                "screen_net_m3s": rep.section.net_m3s if rep else None,
                "screen_gross_m3s": rep.section.gross_m3s if rep else None,
                "wet_faces": rep.section.wet_faces if rep else None,
                "sign_changes": len(summary.sign_change_observations) if summary else None,
            }
            geometry = mapping(row.line) if row.line is not None and not row.line.is_empty else None
            output.write({"geometry": geometry, "properties": properties})
    with fiona.open(destination, layer=_LINE_LAYER) as checked:
        wkt = checked.crs_wkt
        if len(checked) != len(sections) or not wkt or not CRS.from_wkt(wkt).equals(crs, ignore_axis_order=True):
            msg = "The reopened audit layer failed its count or CRS read-back check."
            raise ValueError(msg)


_SCREEN_FIELDS = (
    "length_m",
    "coverage",
    "wet_length_m",
    "positive_m3s",
    "negative_m3s",
    "net_m3s",
    "gross_m3s",
    "normal_fraction",
    "wet_runs",
    "separated_by_dry",
    "valid_faces",
    "wet_faces",
)


def _screen_values(screen: FlowScreen | None) -> tuple[float | int | bool | None, ...]:
    if screen is None:
        return (None,) * len(_SCREEN_FIELDS)
    return (
        screen.length_m,
        screen.coverage,
        screen.wet_length_m,
        screen.positive_m3s,
        screen.negative_m3s,
        screen.net_m3s,
        screen.gross_m3s,
        screen.normal_fraction,
        screen.wet_runs,
        screen.separated_by_dry,
        screen.valid_faces,
        screen.wet_faces,
    )


def _csv_text(value: str) -> str:
    # Preserve full identifiers in the GeoPackage. Prevent formulas when the CSV opens in a spreadsheet.
    return f"'{value}" if value.lstrip().startswith(("=", "+", "-", "@")) else value


def _write_csv(path: Path, sections: tuple[PoAuditSection, ...]) -> None:
    sources = list(dict.fromkeys(row.source for row in sections))
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(
            (
                "role",
                "source_number",
                "input_layer",
                "line_id",
                "time_hours",
                "status",
                "reason",
                *(f"{prefix}_{name}" for prefix in ("section", "before_start", "after_end") for name in _SCREEN_FIELDS),
            )
        )
        for row in sections:
            source_fields = (
                row.source.role,
                sources.index(row.source) + 1,
                _csv_text(row.source.source.layer),
                _csv_text(row.line_id),
            )
            if row.summary is None:
                writer.writerow(
                    (*source_fields, None, "unresolved", _csv_text(row.reason), *([None] * (3 * len(_SCREEN_FIELDS))))
                )
                continue
            for snap in row.summary.snapshots:
                writer.writerow(
                    (
                        *source_fields,
                        snap.time_hours,
                        row.summary.status,
                        "",
                        *_screen_values(snap.section),
                        *_screen_values(snap.before_start),
                        *_screen_values(snap.after_end),
                    )
                )


def _input_signature(paths: Iterable[Path]) -> InputSignature:
    result: InputSignature = {}
    for path in paths:
        stat = path.stat()
        result[path] = (stat.st_size, stat.st_mtime_ns)
    return result


def _check_source_files(expected: InputSignature) -> None:
    current = _input_signature(expected)
    if current != expected:
        changed = [str(path) for path, signature in current.items() if expected[path] != signature]
        msg = f"Audit inputs changed while reading or publishing: {', '.join(changed)}"
        raise ValueError(msg)


def _write_report(
    report: PoAuditReport,
    destination: Path,
    crs: CRS,
    criteria: AuditCriteria,
    sources: Sequence[PoAuditLayer],
    xmdf: Path,
    mesh: Path,
    times: tuple[float, ...],
    provenance: InputSignature,
) -> None:
    manifest = {
        "calculation": "coarse_model_signed_flux_screen",
        "sign": "left_hand_normal_in_original_vertex_order",
        "screen_units": "m^3/s",
        "source_vector": report.vector_source,
        "source_vector_units": report.vector_units,
        "result_crs_wkt": crs.to_wkt(),
        "xmdf": str(xmdf.absolute()),
        "mesh": str(mesh.absolute()),
        "source_file_metadata_size_bytes_mtime_ns": {str(path.absolute()): value for path, value in provenance.items()},
        "native_times_hours": times,
        "criteria": asdict(criteria),
        "inputs": [
            {
                "source_number": index,
                "role": item.role,
                "path": str(item.source.path.absolute()),
                "layer": item.source.layer,
                "id_field": item.id_field,
                "native_po": item.native_po,
            }
            for index, item in enumerate(sources, 1)
        ],
    }
    with staged_new_output(destination) as stage:
        stage.mkdir()
        _write_gpkg(stage / _GPKG, crs, report.sections)
        _write_csv(stage / _CSV, report.sections)
        _style(stage / _QML)
        (stage / _MANIFEST).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        _check_source_files(provenance)


def _prepare(
    sections: list[tuple[PoAuditLayer, str, LineString | None]], criteria: AuditCriteria
) -> tuple[list[PoAuditSection], dict[int, SectionProbes]]:
    rows: list[PoAuditSection] = []
    probes: dict[int, SectionProbes] = {}
    for index, (layer, label, line) in enumerate(sections):
        if line is None:
            rows.append(PoAuditSection(layer, label, None, None, "missing_or_non_linestring_geometry"))
            continue
        try:
            probes[index] = prepare_section(line, criteria)
        except ValueError as exc:
            rows.append(PoAuditSection(layer, label, line, None, str(exc)))
        else:
            rows.append(PoAuditSection(layer, label, line, None))
    return rows, probes


def run_po_audit(
    xmdf: Path,
    mesh: Path,
    *,
    result_crs: CRS,
    confirm_result_si: bool,
    times_hours: Sequence[float],
    layers: Sequence[PoAuditLayer],
    criteria: AuditCriteria,
    output_directory: Path | None = None,
) -> PoAuditReport:
    """Audit named existing and proposed sections at explicitly selected native times."""
    times = tuple(sorted(times_hours))
    if confirm_result_si is not True or not times or not all(map(isfinite, times)) or len(times) != len(set(times)):
        msg = "Confirm SI result units and choose unique finite native times in relative hours."
        raise ValueError(msg)
    if not layers or len({(layer.role, layer.source) for layer in layers}) != len(layers):
        msg = "Select at least one explicit audit source layer and supply each source only once per role."
        raise ValueError(msg)
    paths = tuple(dict.fromkeys((xmdf, mesh, *(layer.source.path for layer in layers))))
    provenance = _input_signature(paths)
    initial, probes = _prepare(_load_sections(layers, result_crs), criteria)
    snapshots: dict[int, list[AuditSnapshot]] = {index: [] for index in probes}
    vector_source = vector_units = None
    for time in times:
        with open_po_vector_reader(xmdf, mesh, time=time, result_crs=result_crs) as reader:
            units = reader.vector_units
            if units not in ("m/s", "m^2/s") or (
                vector_units is not None and (vector_source, vector_units) != (reader.vector_source, units)
            ):
                msg = "The selected XMDF snapshots do not provide consistent supported source vector units and types."
                raise ValueError(msg)
            vector_source, vector_units = reader.vector_source, units
            for index, line_probes in probes.items():
                snapshot = sample_section(
                    line_probes,
                    time_hours=reader.time,
                    sample=reader.sample,
                    vector_units=units,
                    criteria=criteria,
                    support_id=reader.support_id,
                )
                snapshots[index].append(snapshot)
        _check_source_files(provenance)
    sections = tuple(
        PoAuditSection(row.source, row.line_id, row.line, summarize_section(snapshots[index], criteria))
        if index in snapshots
        else row
        for index, row in enumerate(initial)
    )
    report = PoAuditReport(sections, vector_source, vector_units, output_directory)
    if output_directory is not None:
        _write_report(report, output_directory, result_crs, criteria, layers, xmdf, mesh, times, provenance)
    return report
