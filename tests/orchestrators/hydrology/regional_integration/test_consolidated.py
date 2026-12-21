"""Combined report parity, additional methods and conflict/no-clobber checks."""

import csv
import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from ryan_library.functions.hydrology import leinster_screening
from ryan_library.functions.hydrology.regional_flow.methods import METHODS
from ryan_library.functions.hydrology.regional_flow_reporting.excel import dependencies
from ryan_library.functions.hydrology.regional_methods import Region
from ryan_library.orchestrators.hydrology.regional_batch import BatchSite, pilbara_sites
from ryan_library.orchestrators.hydrology.regional_consolidated import CHARTS, RESULTS, export_consolidated
from ryan_library.orchestrators.hydrology.regional_flow_workflow import (
    RFFE_REVIEW_FIELDS,
    read_catchments,
    rffe_request,
)
from ryan_library.orchestrators.hydrology.regional_hydrology_workflow import digest, read_json, run_project

from .test_workflow import FIXTURES, make_config


def _records(book: Any, name: str) -> list[dict[str, Any]]:
    values = list(book[name].values)
    return [dict(zip(values[3], row, strict=True)) for row in values[4:]]


def _project(tmp_path: Path, source: Path) -> Path:
    config = make_config(tmp_path, source)
    payload = read_json(config)
    rffe = tmp_path / "rffe.csv"
    first = read_catchments(source)[0]
    _, request = rffe_request(first)
    with rffe.open("w", newline="", encoding="utf8") as stream:
        writer = csv.writer(stream)
        writer.writerow(RFFE_REVIEW_FIELDS)
        writer.writerows(
            (first.identifier, request, aep, q, q / 2, q * 2, "Synthetic fixture only")
            for aep, q in zip((50, 20, 10, 5, 2, 1), (10, 20, 30, 40, 50, 60), strict=True)
        )
    payload["reviewed_rffe"] = {"path": str(rffe), "sha256": digest(rffe), "review_evidence": "Synthetic"}
    payload["data_dictionary"] = True
    config.write_text(json.dumps(payload), encoding="utf8")
    return run_project(config)


def test_consolidated_parity(tmp_path: Path) -> None:
    project = _project(tmp_path, FIXTURES / "catchments.csv")
    before = {p: digest(p) for p in project.rglob("*") if p.is_file()}
    output = tmp_path / "combined"
    workbook = export_consolidated(project, output, methods=METHODS)
    book = dependencies().load_workbook(workbook)
    original = dependencies().load_workbook(project / "excel" / "regional_flow_report.xlsx")
    try:
        assert book.sheetnames[0] == "Regional Flow Summary"
        for duplicate in (
            "Flavell Summary",
            "RFFE Summary",
            "Results",
            "Flows",
            "Plot Data",
            "Method inventory",
            "Held screening",
        ):
            assert duplicate not in book.sheetnames
        assert len(book.sheetnames) == len(set(book.sheetnames))
        assert _records(book, "Regional Flow Summary") == _records(original, "Regional Flow Summary")
        for name in ("Optional RFFP Max", "Flavell 2000", "Flavell 2006", "RFFE Requests", "Method notes"):
            assert _records(book, name) == _records(original, name)
        native = _records(original, "Flows")
        merged = _records(book, RESULTS)
        assert len(native) == len(merged) == 36
        indexed = {r["CSV record"]: r for r in merged}
        for row in native:
            final = indexed[row["CSV record"]]
            for col in (
                "Catchment",
                "Method ID",
                "Annual AEP (%)",
                "Source ARI (yr)",
                "Peak flow (m³/s)",
                "Lower bound (m³/s)",
                "Upper bound (m³/s)",
                "Status code",
                "Reason",
                "Warnings",
                "RFFE request ID",
            ):
                assert final[col] == row[col]
        assert sum(r["Peak flow (m³/s)"] is not None for r in merged) == 18
        assert sum(r["Record origin"] == "Sealed project + comparison batch" for r in merged) == 30
        methods = _records(book, "Method Catalogue")
        assert len({r["Method ID"] for r in methods}) == len(methods)
        assert any(r["Method ID"] == "ARR_RFFE" for r in methods)
        assert {"Method limit", "Catchment check"} == {r["Scope"] for r in _records(book, "Method Applicability")}
        assert any(r["Batch events"] for r in _records(book, "Calculation Trace"))
        graphs = book[CHARTS]._charts
        assert len(graphs) == 1
        assert len(graphs[0].series) == 3
        assert all(s.xVal.numRef.f.startswith("'Flow Results'!") for s in graphs[0].series)
        assert all(c.data_type not in ("f", "e") for tab in book for row in tab for c in row)
    finally:
        book.close()
        original.close()
    assert before == {p: digest(p) for p in project.rglob("*") if p.is_file()}
    manifest = read_json(output / "report_manifest.json")
    assert manifest["outputs"] == {workbook.name: digest(workbook)}
    with pytest.raises(ValueError, match="new output"):
        export_consolidated(project, output)
    with pytest.raises(ValueError, match="disagree"):
        export_consolidated(project, tmp_path / "conflict", methods=METHODS, basis={METHODS[0]: "annual"})
    assert not (tmp_path / "conflict").exists()


def test_additional_regional_method(tmp_path: Path) -> None:
    source = tmp_path / "catchments.csv"
    with (FIXTURES / "catchments.csv").open(encoding="utf8", newline="") as stream:
        row = next(csv.DictReader(stream))
    row.update(catchment_id="S1", region="leinster", area_km2="2", mainstream_length_km="2.5", eas_m_per_km="8")
    with source.open("w", encoding="utf8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(row))
        writer.writeheader()
        writer.writerow(row)
    project = _project(tmp_path, source)
    site = pilbara_sites(project / "native_run" / "catchments.csv")[0]
    review = leinster_screening.Review(
        "S1",
        2,
        2.5,
        "Synthetic",
        "leinster",
        "representative_incised_channel",
        "Synthetic",
        8,
        "equal_area_mainstream",
        "Synthetic",
    )
    sites = [BatchSite(replace(site.inputs, leinster=review), (Region("leinster", "Synthetic mapping", True),))]
    path = export_consolidated(project, tmp_path / "combined", sites=sites, methods=[leinster_screening.SLOPE])
    book = dependencies().load_workbook(path)
    try:
        additional = [r for r in _records(book, RESULTS) if r["Method ID"] == leinster_screening.SLOPE]
        assert len(additional) == 6
        assert all(r["Peak flow (m³/s)"] is not None and r["Status code"] == "COMPARISON_ONLY" for r in additional)
        assert "GF-L12-S (m³/s)" in list(book["Regional Flow Summary"].values)[3]
        assert any(r["GF-L12-S (m³/s)"] is not None for r in _records(book, "Regional Flow Summary"))
        assert any(r["Method ID"] == leinster_screening.SLOPE for r in _records(book, "Calculation Trace"))
        assert len(book[CHARTS]._charts[0].series) == 2
    finally:
        book.close()
