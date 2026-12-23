"""Exercise reviewed project selection without a live GIS or rainfall provider."""

import csv
import json
from datetime import date
from math import log
from pathlib import Path

import pytest

from ryan_library.functions.hydrology import kimberley_screening as k
from ryan_library.functions.hydrology import leinster_screening as g
from ryan_library.functions.hydrology import wheatbelt_screening as w
from ryan_library.functions.hydrology.rainfall_inputs.legacy_arr87 import (
    ARR87ContinuousEvent,
    ARR87Curve,
    qualify_arr87_continuous_curves,
)
from ryan_library.functions.hydrology.rainfall_inputs.qualification import Location, Receipt
from ryan_library.functions.hydrology.regional_flow_reporting.excel import dependencies
from ryan_library.functions.hydrology.regional_methods import method_catalogue
from ryan_library.orchestrators.hydrology.regional_hydrology_workflow import digest, read_json, run_project

from .test_consolidated import workbook_records
from .test_workflow import FIXTURES, make_config


def _pin(path: Path) -> dict[str, str]:
    return {"path": str(path), "sha256": digest(path), "review_evidence": "Synthetic test only"}


def _region(name: str, covers: bool = True, km: float = 0) -> dict[str, object]:
    return {"name": name, "source": "Synthetic reviewed boundary", "covers_catchment": covers, "distance_km": km}


def _historical(root: Path, cid: str, lat: float, lon: float, depths: tuple[float, ...]) -> dict[str, object]:
    raw = root / f"{cid}.txt"
    raw.write_text("Synthetic archived coefficient receipt; not provider data", encoding="utf8")
    centroid = Location(lat, lon, "EPSG:4326", "centroid")
    date_checked = date(2026, 12, 20)
    receipt = Receipt(
        "ARR1987_polynomial",
        "BoM ARR87 coefficients",
        "ARR1987",
        "synthetic-v1",
        "https://example.com",
        "Synthetic test",
        Location(lat, lon, "EPSG:4326", "point"),
        date_checked,
        date_checked,
        digest(raw),
        "fixture",
        ("Synthetic evaluation only",),
        "ln(mm/h) coefficients A-G; ln(hours)",
        True,
    )
    slope = log(1.25 / 2) / log(2)
    curves = tuple(
        ARR87Curve(y, (log(d / 12) - slope * log(12), slope, 0, 0, 0, 0, 0))
        for y, d in zip((2, 5, 10, 20, 50, 100), depths, strict=True)
    )
    result = qualify_arr87_continuous_curves(
        curves,
        receipt,
        raw,
        requested=centroid,
        events=[ARR87ContinuousEvent(24, 50, "test")],
        required_provider_version=receipt.provider_version,
        as_of=date_checked,
        max_age_days=1,
    )
    manifest = root / f"{cid}.json"
    result.write_manifest(manifest)
    return {"catchment_id": cid, "manifest": _pin(manifest), "raw_source": _pin(raw)}


def test_regional_project_selection(tmp_path: Path) -> None:
    with (FIXTURES / "catchments.csv").open(encoding="utf8", newline="") as stream:
        node, held = list(csv.DictReader(stream))

    def site(cid: str, a: str, length: str, eas: str, lat: str, lon: str) -> dict[str, str]:
        return dict(
            node,
            catchment_id=cid,
            region="other",
            area_km2=a,
            mainstream_length_km=length,
            eas_m_per_km=eas,
            centroid_lat_deg=lat,
            centroid_lon_deg=lon,
            outlet_lat_deg=lat,
            outlet_lon_deg=lon,
            rain_12h_50ari_mm="",
            rain_24h_50ari_mm="",
        )

    gold = site("GOLD", "2", "2.5", "8", "-28", "120")
    kim = site("KIM", "1000", "60", "4", "-16", "127")
    wheat = site("WHEAT", "100", "20", "4", "-32", "117")
    unknown = site("UNKNOWN", "100", "20", "4", "-32", "117")
    source = tmp_path / "catchments.csv"
    with source.open("w", encoding="utf8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(node))
        writer.writeheader()
        writer.writerows([node, held, gold, kim, wheat, unknown])
    cfg = make_config(tmp_path, source)
    payload = read_json(cfg)
    payload["historical_ifd"] = [
        _historical(tmp_path, "NODE", -22.5, 118.5, (50, 70, 100, 120, 152, 200)),
        _historical(tmp_path, "KIM", -16, 127, (96, 128, 152, 184, 232, 280)),
        _historical(tmp_path, "WHEAT", -32, 117, (30, 40, 50, 60, 80, 90)),
    ]
    # Native 50-year depths must agree with archived evidence.
    node["rain_12h_50ari_mm"], node["rain_24h_50ari_mm"] = "", ""
    with source.open("w", encoding="utf8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(node))
        writer.writeheader()
        writer.writerows([node, held, gold, kim, wheat, unknown])
    payload["reviewed_catchments"] = _pin(source)
    selection = tmp_path / "selection.json"
    selection.write_text(
        json.dumps(
            {
                "schema": "regional-selection-v1",
                "nearby_km": 10,
                "sites": [
                    {
                        "catchment_id": "NODE",
                        "regions": [_region("flavell_pilbara"), _region("pilbara")],
                        "arr1987": {
                            "physical_class": "loam",
                            "physical_evidence": "test",
                            "mar_basis": "ARR1987_chart",
                            "mar_source": "test",
                        },
                    },
                    {"catchment_id": "HELD", "regions": []},
                    {
                        "catchment_id": "GOLD",
                        "regions": [_region("leinster", False, 0), _region("pilbara", False, 20)],
                        "leinster": {"physical_class": "representative_incised_channel", "physical_reference": "test"},
                    },
                    {
                        "catchment_id": "KIM",
                        "regions": [_region("flavell_kimberley")],
                        "kimberley": {
                            "physical_class": "rugged_inland",
                            "physical_reference": "test",
                            "study_region": "central_kimberley",
                        },
                    },
                    {
                        "catchment_id": "WHEAT",
                        "regions": [_region("flavell_wheatbelt")],
                        "wheatbelt": {
                            "soil": "reviewed_loam",
                            "clearing": [80, 20, 0],
                            "history": "reviewed_comparable",
                            "storage": "reviewed_representative",
                            "physical_reference": "test",
                            "growth": "semi-log",
                        },
                    },
                    {"catchment_id": "UNKNOWN", "regions": []},
                ],
            }
        ),
        encoding="utf8",
    )
    payload["regional_selection"] = _pin(selection)
    cfg.write_text(json.dumps(payload), encoding="utf8")
    output = run_project(cfg)
    book = dependencies().load_workbook(output / "excel" / "regional_hydrology_consolidated.xlsx")
    try:
        decisions = {
            (r["Catchment"], r["Method ID"]): r
            for r in workbook_records(book, "Method Applicability")
            if r["Scope"] == "Method selection"
        }
        assert len(decisions) == 6 * len(method_catalogue()) == 192
        assert decisions["HELD", g.SLOPE]["Check"] == "Geometry held"
        assert decisions["UNKNOWN", g.SLOPE]["Check"] == "Not assessed"
        assert decisions["GOLD", "ARR1987_PILBARA_PRM"]["Check"] == "Outside search radius"
        assert decisions["GOLD", g.SLOPE]["Category"] == "nearby"
        assert decisions["GOLD", g.SLOPE]["Check"] == "Calculated (comparison only)"
        assert decisions["GOLD", g.NO_SLOPE]["Check"] == "Blocked"
        flows = workbook_records(book, "Flow Results")
        for cid, method in [
            ("NODE", "ARR1987_PILBARA_IFM"),
            ("NODE", "ARR1987_PILBARA_PRM"),
            ("KIM", k.MAXIMUM),
            ("WHEAT", w.METHOD),
        ]:
            assert any(
                r["Catchment"] == cid and r["Method ID"] == method and r["Peak flow (m³/s)"] is not None for r in flows
            ), (cid, method, decisions[cid, method])
        assert all(r["Peak flow (m³/s)"] is None for r in flows if r["Catchment"] == "HELD")
    finally:
        book.close()
    assert digest(output / "regional_selection.json") == digest(selection)
    payload["output_dir"] = "bad"
    selection.write_text("{}", encoding="utf8")
    cfg.write_text(json.dumps(payload), encoding="utf8")
    with pytest.raises(ValueError, match="changed reviewed input"):
        run_project(cfg)
    assert not (tmp_path / "bad").exists()


def test_pilbara_fringe_keeps_native_refusal(tmp_path: Path) -> None:
    with (FIXTURES / "catchments.csv").open(encoding="utf8", newline="") as stream:
        node, held = list(csv.DictReader(stream))
    node["region"] = "other"
    source = tmp_path / "catchments.csv"
    with source.open("w", encoding="utf8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(node))
        writer.writeheader()
        writer.writerows([node, held])
    cfg = make_config(tmp_path, source)
    payload = read_json(cfg)
    selection = tmp_path / "selection.json"
    sites: list[dict[str, object]] = [
        {"catchment_id": "NODE", "regions": [_region("flavell_pilbara", False, 0)]},
        {"catchment_id": "HELD", "regions": [_region("leinster")]},
    ]
    evidence = {"schema": "regional-selection-v1", "nearby_km": 0, "sites": sites}
    selection.write_text(json.dumps(evidence), encoding="utf8")
    payload["regional_selection"] = _pin(selection)
    cfg.write_text(json.dumps(payload), encoding="utf8")
    with pytest.raises(ValueError, match="Held geometry cannot acquire"):
        run_project(cfg)
    assert not (tmp_path / "review").exists()
    sites[1]["regions"] = []
    selection.write_text(json.dumps(evidence), encoding="utf8")
    payload["regional_selection"] = _pin(selection)
    cfg.write_text(json.dumps(payload), encoding="utf8")
    output = run_project(cfg)
    book = dependencies().load_workbook(output / "excel" / "regional_hydrology_consolidated.xlsx")
    try:
        flows = [
            r
            for r in workbook_records(book, "Flow Results")
            if r["Catchment"] == "NODE" and r["Method ID"].startswith("FLAVELL")
        ]
        assert any(r["Category"] == "nearby" and r["Peak flow (m³/s)"] is not None for r in flows)
        assert all(r["Status code"] == "UNSUITABLE_REGION" for r in flows)
        assert not book["Flood Frequency Charts"]._charts
    finally:
        book.close()


def test_held_annual_events_retain_source_notation(tmp_path: Path) -> None:
    source = FIXTURES / "catchments.csv"
    with source.open(encoding="utf8", newline="") as stream:
        node = next(csv.DictReader(stream))
    cfg = make_config(tmp_path, source)
    payload = read_json(cfg)
    payload["requested_method_families"] = ["pilbara", "rffe", "arr1987"]

    method = "ARR1987_PILBARA_IFM"
    requests = tmp_path / "requests.json"
    requested = (0, 2, 101)
    requests.write_text(
        json.dumps(
            [
                {
                    "review": {
                        **{k: node[k] for k in ("catchment_id", "geometry_source", "slope_method", "slope_source")},
                        "regions": [],
                        "quantities": {},
                    },
                    "method": method,
                    "frequency": frequency,
                    "frequency_kind": "annual_AEP_percent",
                }
                for frequency in requested
            ]
        ),
        encoding="utf8",
    )
    payload["arr1987_requests"] = _pin(requests)
    selection = tmp_path / "selection.json"
    selection.write_text(
        json.dumps(
            {
                "schema": "regional-selection-v1",
                "nearby_km": 0,
                "sites": [
                    {
                        "catchment_id": "NODE",
                        "regions": [_region("flavell_pilbara"), _region("pilbara")],
                        "arr1987": {
                            "physical_class": "loam",
                            "physical_evidence": "Synthetic",
                            "mar_basis": "ARR1987_chart",
                            "mar_source": "Synthetic",
                        },
                    },
                    {"catchment_id": "HELD", "regions": []},
                ],
            }
        ),
        encoding="utf8",
    )
    payload["regional_selection"] = _pin(selection)
    cfg.write_text(json.dumps(payload), encoding="utf8")

    output = run_project(cfg)
    book = dependencies().load_workbook(output / "excel" / "regional_hydrology_consolidated.xlsx")
    try:
        results = [
            row
            for row in workbook_records(book, "Flow Results")
            if row["Catchment"] == "NODE" and row["Method ID"] == method
        ]
        held = {row["Source event value"]: row for row in results if row["Record origin"] == "Held screening"}
        assert set(held) == set(requested)
        for frequency, row in held.items():
            assert row["Event"] == f"annual_AEP_percent: {frequency}"
            assert row["Source event kind"] == "annual_AEP_percent"
            assert row["Status code"] == "UNSUPPORTED_EVENT"
            assert row["Annual AEP (%)"] is None
            assert row["Peak flow (m³/s)"] is None
        calculated = next(row for row in results if row["Event"] == "1 in 50 years")
        assert calculated["Source event kind"] == "ARI_year"
        assert calculated["Source event value"] == 50
        assert calculated["Peak flow (m³/s)"] > 0
        summary = next(
            row
            for row in workbook_records(book, "Regional Flow Summary")
            if row["Catchment"] == "NODE" and row["Event"] == "1 in 50 years"
        )
        assert summary["ARR1987 PILBARA IFM (m³/s)"] == calculated["Peak flow (m³/s)"]
        charts = book["Flood Frequency Charts"]._charts
        assert len(charts) == 1
        assert len(charts[0].series) == 2  # Both native Flavell series have a resolved annual probability.
    finally:
        book.close()
