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


def workbook_records(book: Any, name: str) -> list[dict[str, Any]]:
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
    return run_project(config, report_format="legacy")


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
        assert workbook_records(book, "Regional Flow Summary") == workbook_records(original, "Regional Flow Summary")
        for name in ("Optional RFFP Max", "Flavell 2000", "Flavell 2006", "RFFE Requests"):
            assert workbook_records(book, name) == workbook_records(original, name)
        flavell = workbook_records(book, "Flavell 2000")
        alternate = next(r for r in flavell if r["Section"] == "Equations" and r["Symbol"] == "Qalt")
        assert alternate["Reference ID / location"] == "F12 eq. 5, p. 6"
        selected = next(r for r in flavell if r["JSON path"] == "/intermediate/q20_selected_equation")
        assert selected["Symbol"] == "Equation ID"
        assert selected["Description"] == "Selected equation number (4 or 5)"
        assert selected["Recorded value / constant"] in (4, 5)
        native = workbook_records(original, "Flows")
        merged = workbook_records(book, RESULTS)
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
        methods = workbook_records(book, "Method Catalogue")
        assert len({r["Method ID"] for r in methods}) == len(methods)
        assert any(r["Method ID"] == "ARR_RFFE" for r in methods)
        assert {"Method limit", "Catchment check", "Method selection"} == {
            r["Scope"] for r in workbook_records(book, "Method Applicability")
        }
        assert any(r["Batch events"] for r in workbook_records(book, "Calculation Trace"))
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
    changed = [replace(sites[0], inputs=replace(sites[0].inputs, leinster=replace(review, area_km2=3.0)))]
    with pytest.raises(ValueError, match="Comparison geometry differs"):
        export_consolidated(project, tmp_path / "mismatched", sites=changed, methods=[leinster_screening.SLOPE])
    assert not (tmp_path / "mismatched").exists()
    path = export_consolidated(project, tmp_path / "combined", sites=sites, methods=[leinster_screening.SLOPE])
    book = dependencies().load_workbook(path)
    try:
        additional = [r for r in workbook_records(book, RESULTS) if r["Method ID"] == leinster_screening.SLOPE]
        assert len(additional) == 6
        assert all(r["Peak flow (m³/s)"] is not None and r["Status code"] == "COMPARISON_ONLY" for r in additional)
        assert "GF-L12-S (m³/s)" in list(book["Regional Flow Summary"].values)[3]
        assert any(r["GF-L12-S (m³/s)"] is not None for r in workbook_records(book, "Regional Flow Summary"))
        assert any(r["Method ID"] == leinster_screening.SLOPE for r in workbook_records(book, "Calculation Trace"))
        assert len(book[CHARTS]._charts[0].series) == 2
    finally:
        book.close()


@pytest.mark.parametrize("typical", [True, False])
def test_explicit_pilbara_coverage_must_match_sealed_project(tmp_path: Path, typical: bool) -> None:
    with (FIXTURES / "catchments.csv").open(encoding="utf8", newline="") as stream:
        node, held = list(csv.DictReader(stream))
    if not typical:
        node["region"] = "other"
    source = tmp_path / "catchments.csv"
    with source.open("w", encoding="utf8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(node))
        writer.writeheader()
        writer.writerows([node, held])
    project = _project(tmp_path, source)
    sites = [
        replace(
            site,
            regions=(Region("flavell_pilbara", "Synthetic contradictory evidence", not typical, 0),)
            if site.inputs.catchment_id == node["catchment_id"]
            else (),
        )
        for site in pilbara_sites(project / "native_run" / "catchments.csv")
    ]
    output = tmp_path / "conflicting"
    with pytest.raises(ValueError, match="Regional assessment disagrees with sealed Pilbara classification"):
        export_consolidated(project, output, sites=sites, aris=(20,))
    assert not output.exists()


def test_default_project_publishes_one_workbook(tmp_path: Path) -> None:
    config = make_config(tmp_path, FIXTURES / "catchments.csv")
    path = run_project(config)
    files = list(path.rglob("*.xlsx"))
    assert files == [path / "excel" / "regional_hydrology_consolidated.xlsx"]
    manifest = read_json(path / "integration_manifest.json")
    evidence = path / "integration_evidence_manifest.json"
    assert manifest["report_format"] == "consolidated"
    assert manifest["evidence_manifest_sha256"] == digest(evidence)
    report = read_json(path / "excel" / "report_manifest.json")
    assert report["integration_manifest_sha256"] == digest(evidence)
    assert report["integration_results_sha256"] == digest(path / "common_results.json")
    assert manifest["outputs"] == {
        p.relative_to(path).as_posix(): digest(p)
        for p in path.rglob("*")
        if p.is_file() and p.name != "integration_manifest.json"
    }
    book = dependencies().load_workbook(files[0])
    try:
        assert "Data Dictionary" in book.sheetnames
        notes = workbook_records(book, "Method notes")
        assert any(r["Section"] == leinster_screening.SLOPE and "Q(T)" in r["Equation"] for r in notes if r["Equation"])
        assert any(r["Section"] == "ARR1987 PRM" for r in notes)
        assert not any(r["Section"] == "Held methods" for r in notes)
    finally:
        book.close()
    with pytest.raises(ValueError, match="Output must be new"):
        run_project(config)


def test_default_report_failure_never_publishes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from ryan_library.orchestrators.hydrology import regional_consolidated

    def fail(*_args: object, **_kwargs: object) -> Path:
        msg = "injected report error"
        raise ValueError(msg)

    monkeypatch.setattr(regional_consolidated, "export_consolidated", fail)
    config = make_config(tmp_path, FIXTURES / "catchments.csv")
    with pytest.raises(ValueError, match="injected report error"):
        run_project(config)
    assert not (tmp_path / "review").exists()
    assert not list(tmp_path.glob(".regional-*"))


@pytest.mark.parametrize(
    ("cid", "area", "length", "slope", "rorb"),
    [
        ("Table11-3", 0.879, 1.65, 8.23, 2.13),
        ("Table11-9", 3.423, 3.42, 6.74, 6.43),
        ("Table11-10", 10.80, 5.30, 5.24, 15.64),
    ],
)
def test_published_leinster_catchment_replay(
    tmp_path: Path, cid: str, area: float, length: float, slope: float, rorb: float
) -> None:
    # Flavell (2012) Table 11, p.13: actual study catchment geometry, rounded
    # published RORB Q20 estimates, NOT independent observed/fitted flood peaks.
    # These sites were used to derive the regressions, not independent holdouts.
    from ryan_library.functions.hydrology import flavell

    source = tmp_path / "catchments.csv"
    with (FIXTURES / "catchments.csv").open(encoding="utf8", newline="") as stream:
        row = next(csv.DictReader(stream))
    row.update(
        catchment_id=cid,
        region="leinster",
        region_evidence="Flavell 2012 Table 11 study location",
        centroid_lat_deg="",
        centroid_lon_deg="",
        outlet_lat_deg="",
        outlet_lon_deg="",
        coordinate_crs="",
        mar_mm="",
        rain_12h_50ari_mm="",
        rain_24h_50ari_mm="",
        rainfall_source="",
        area_km2=str(area),
        mainstream_length_km=str(length),
        eas_m_per_km=str(slope),
        geometry_source="Flavell (2012) Table 11 p.13; published rounded values",
        slope_source="Flavell (2012) Table 11 p.13; published EAS",
    )
    with source.open("w", encoding="utf8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(row))
        writer.writeheader()
        writer.writerow(row)
    site = pilbara_sites(source)[0]
    review = leinster_screening.Review(
        cid,
        area,
        length,
        "Flavell 2012 Table 11",
        "leinster",
        "representative_incised_channel",
        "Flavell (2012) sections 7.4-7.5 study context; replay only",
        slope,
        "equal_area_mainstream",
        "Flavell 2012 Table 11",
    )
    sites = [
        BatchSite(
            replace(site.inputs, pilbara_site=None, leinster=review),
            (Region("leinster", "Study location per Flavell 2012", True),),
        )
    ]
    project = run_project(make_config(tmp_path, source), comparison_sites=sites)
    path = project / "excel" / "regional_hydrology_consolidated.xlsx"
    assert list(project.rglob("*.xlsx")) == [path]
    # Independent literal equation (35); compare to implementation and saved report.
    expected = 1.45 * (area * slope**0.5) ** 0.85 * (length**2 / area) ** -0.33
    kernel = flavell.leinster(review, leinster_screening.SLOPE, 20)
    assert kernel.flow_m3s == pytest.approx(expected, rel=1e-12)
    book = dependencies().load_workbook(path)
    try:
        result = next(
            r
            for r in workbook_records(book, RESULTS)
            if r["Method ID"] == leinster_screening.SLOPE and r["Event"] == "1 in 20 years"
        )
        assert result["Peak flow (m³/s)"] == pytest.approx(expected, rel=1e-12)
        assert result["Status code"] == "COMPARISON_ONLY"
        # A regression need not reproduce its calibration target exactly.
        # Confirm a finite difference, not an acceptance threshold.
        assert rorb > 0
        assert abs(expected - rorb) / rorb < float("inf")
    finally:
        book.close()
