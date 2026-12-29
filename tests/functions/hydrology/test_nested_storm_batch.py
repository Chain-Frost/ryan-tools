"""Batch integration tests. No real network calls or native TUFLOW launches."""

from __future__ import annotations

import csv
import hashlib
import json
from dataclasses import replace
from importlib import import_module
from math import fsum
from pathlib import Path
from runpy import run_path
from typing import Any

import fiona
import pytest
from openpyxl import load_workbook
from pyproj import Transformer
from shapely.geometry import LineString, MultiPolygon, Polygon, box, mapping
from shapely.geometry.base import BaseGeometry

from ryan_library.functions.excel_export import ExcelExporter
from ryan_library.functions.hydrology import datapack_ifd
from ryan_library.functions.hydrology.nested_storm_cache import ArrPointCache, point_request
from ryan_library.functions.hydrology.nested_storm_catchments import (
    CatchmentInput,
    discover_catchments,
    read_catchments,
)
from ryan_library.functions.hydrology.nested_storm_sources import curve_from_arr_response, read_arr_response
from ryan_library.functions.hydrology.nested_storm_tuflow import column_bundle_files, validate_column_bundle
from ryan_library.functions.hydrology.nested_storms import EventLosses, generate_storm
from ryan_library.functions.hydrology.rainfall_loss_screening import LossSpec
from ryan_library.orchestrators.hydrology.nested_storm_batch import BatchConfig, prepare_batch, run_batch
from ryan_library.orchestrators.tuflow.rainfall_regions import RegionLayer, review_regions

FIXTURES = Path(__file__).parent / "fixtures" / "arr_cached"
WRAPPER = Path(__file__).parents[3] / "ryan-scripts/hydrology-python/generate_nested_storms.py"


def _write_layer(
    path: Path,
    rows: list[tuple[BaseGeometry, int, str]],
    *,
    layer: str = "code",
    crs: str | None = "EPSG:32750",
) -> None:
    driver = "ESRI Shapefile" if path.suffix == ".shp" else "GPKG"
    with fiona.open(
        path,
        "w",
        driver=driver,
        layer=layer,
        crs=crs,
        schema={
            "geometry": "Polygon" if driver == "ESRI Shapefile" else "Unknown",
            "properties": {"Code": "int", "Group": "str"},
        },
    ) as dataset:
        for geometry, code, group in rows:
            dataset.write({"geometry": mapping(geometry), "properties": {"Code": code, "Group": group}})


def _site(path: Path, offset: float = 0) -> CatchmentInput:
    polygon = box(500000 + offset, 6500000, 502000 + offset, 6502000)
    _write_layer(path, [(polygon, 1, "A")])
    return CatchmentInput(path)


def _config(tmp_path: Path, inputs: tuple[CatchmentInput, ...]) -> BatchConfig:
    return BatchConfig(
        catchment_inputs=inputs,
        request_crs="EPSG:4326",
        aeps=("1%",),
        durations=(60, 180),
        timestep=5,
        loadings=("FL", "ML", "BL"),
        include_baseline=True,
        climate_scenarios=(),
        baseline_year=2030,
        apply_arf=True,
        losses={"spec": {"initial_loss_mm": 12, "continuing_loss_mm_per_hour": 2}},
        output=tmp_path / "output",
        cache=tmp_path / "cache",
        snapshot="test",
        allow_network=True,
        max_requests=30,
        kinds=("gross", "excess"),
    )


def _mock_arr(monkeypatch: pytest.MonkeyPatch, *, fail_status: int | None = None) -> list[dict[str, Any]]:
    """Retained numerical tables as test doubles, not genuine site-specific responses.

    Climate and baseline extracts originated at different sites. Combining the
    tables and replacing coordinates here is deliberately synthetic; production
    code never does this.
    """
    api = import_module("pytuflow.arr.api_client")
    requests: list[dict[str, Any]] = []

    def fetch(client: Any, config: Any) -> Any:
        assert config.max_retries == 0
        params = client.build_params(config)
        requests.append(params)
        if fail_status is not None:
            msg = f"HTTP {fail_status}"
            raise api.ArrApiError(msg)
        data = json.loads((FIXTURES / "baseline.json").read_text(encoding="utf-8"))
        data["input_data"] = {"Latitude": params["lat_coord"], "Longitude": params["lon_coord"]}
        data["version"] = "synthetic-arr"
        if "ClimateChange" in params:
            cc = json.loads((FIXTURES / "climate.json").read_text(encoding="utf-8"))
            data["layers"]["ClimateChange"] = cc["layers"]["ClimateChange"]
        return api.ArrApiResponse(data)

    monkeypatch.setattr(api.ArrApiClient, "fetch", fetch)
    return requests


def test_gis_dissolve_overlap_holes_and_mixed_codes(tmp_path: Path) -> None:
    path = tmp_path / "domain.gpkg"
    outer = box(500000, 6500000, 502000, 6502000)
    hole = box(500800, 6500800, 501200, 6501200)
    ring = outer.difference(hole)
    assert isinstance(ring, Polygon)
    overlap = box(500000, 6500000, 500300, 6500300)
    _write_layer(path, [(ring, 1, "A"), (overlap, 1, "A"), (box(0, 0, 100, 100), 0, "A")])
    with pytest.raises(ValueError, match="non-active"):
        read_catchments((CatchmentInput(path),), request_crs="EPSG:4326")
    result = read_catchments((CatchmentInput(path, accept_mixed_codes=True),), request_crs="EPSG:4326")[0]
    assert result.area_km2 == pytest.approx(3.84, rel=0.002)
    assert isinstance(result.geometry, Polygon)
    assert len(result.geometry.interiors) == 1
    assert any("outside" in warning for warning in result.warnings)
    assert not result.geometry.covers(result.geometry.centroid)
    assert result.longitude == pytest.approx(117.0106, abs=0.002)
    assert result.latitude < 0


def test_gis_discovery_layers_groups_and_invalid(tmp_path: Path) -> None:
    path = tmp_path / "2d_code_A.gpkg"
    poly = box(116.0, -31.0, 116.01, -30.99)
    multi = MultiPolygon([poly, box(116.03, -31.0, 116.04, -30.99)])
    _write_layer(path, [(multi, 1, "first"), (box(116.1, -31, 116.11, -30.99), 1, "second")], crs="EPSG:4326")
    _write_layer(path, [(poly, 1, "one")], layer="other", crs="EPSG:4326")
    shp = tmp_path / "2d_code_B.shp"
    _write_layer(shp, [(poly, 1, "B")], crs="EPSG:4326")
    assert len(discover_catchments((), (tmp_path,), ("2d_code*.gpkg", "2d_code*.shp"), recursive=False)) == 2
    with pytest.raises(ValueError, match="ambiguous"):
        read_catchments((CatchmentInput(path),), request_crs="EPSG:4326")
    inputs = (CatchmentInput(path, layer="code", group_by="Group", catchment_id="A"), CatchmentInput(shp))
    sites = read_catchments(inputs, request_crs="EPSG:4326")
    assert [s.identity for s in sites] == ["A_first", "A_second", "2d_code_B"]
    assert sites[0].area_km2 == pytest.approx(sites[1].area_km2 * 2, rel=0.003)
    assert isinstance(sites[0].geometry, MultiPolygon)
    with pytest.raises(ValueError, match="duplicate"):
        read_catchments((CatchmentInput(shp), CatchmentInput(shp)), request_crs="EPSG:4326")
    bad = tmp_path / "bad.shp"
    _write_layer(bad, [(poly, 1, "B")], crs=None)
    with pytest.raises(ValueError, match="missing CRS"):
        read_catchments((CatchmentInput(bad),), request_crs="EPSG:4326")
    invalid = tmp_path / "invalid.gpkg"
    bowtie = Polygon([(0, 0), (1, 1), (1, 0), (0, 1), (0, 0)])
    _write_layer(invalid, [(bowtie, 1, "B")], crs="EPSG:4326")
    with pytest.raises(ValueError, match="valid nonempty"):
        read_catchments((CatchmentInput(invalid),), request_crs="EPSG:4326")
    line = tmp_path / "line.gpkg"
    _write_layer(line, [(LineString([(116, -31), (116.01, -30.99)]), 1, "B")], crs="EPSG:4326")
    with pytest.raises(ValueError, match="valid nonempty"):
        read_catchments((CatchmentInput(line),), request_crs="EPSG:4326")


def test_wa_projected_multipart_retains_hole_and_window(tmp_path: Path) -> None:
    to_utm = Transformer.from_crs("EPSG:4283", "EPSG:32750", always_xy=True)

    def projected_box(west: float, south: float, east: float, north: float) -> Polygon:
        return Polygon([to_utm.transform(x, y) for x, y in box(west, south, east, north).exterior.coords])

    outer = projected_box(117.955, -22.27, 118.02, -22.23)
    hole = projected_box(117.963, -22.265, 117.98, -22.245)
    ring = Polygon(outer.exterior.coords, [hole.exterior.coords])
    footprint = MultiPolygon([ring, projected_box(118.027, -22.265, 118.037, -22.255)])
    path = tmp_path / "west.gpkg"
    _write_layer(path, [(footprint, 1, "A")])
    site = read_catchments((CatchmentInput(path),), request_crs="EPSG:4283")[0]

    # The legacy equal-area centroid is stable in metres across PROJ versions.
    # Use the installed PROJ to convert that reference to the request datum.
    legacy_laea = "+proj=laea +lat_0=-22.254827331982924 +lon_0=118.00000003336297 +datum=WGS84 +units=m +no_defs"
    to_gda94 = Transformer.from_crs(legacy_laea, "EPSG:4283", always_xy=True, allow_ballpark=False)
    expected_centroid = to_gda94.transform(-856.581599529, 567.076802228, errcheck=True)
    assert (site.longitude, site.latitude) == pytest.approx(expected_centroid, abs=1e-8)
    assert site.area_km2 == pytest.approx(26.938147286, abs=1e-6)
    assert isinstance(site.geometry, MultiPolygon)
    small, large = sorted(site.geometry.geoms, key=lambda part: part.area)
    assert len(small.exterior.coords) == 9
    assert len(large.exterior.coords) == 25
    assert len(small.interiors) == 0
    assert len(large.interiors) == 1
    assert len(large.interiors[0].coords) == 11
    rows, cols, areas = datapack_ifd.native_window(site.geometry)
    assert (rows, cols) == (slice(349, 351), slice(208, 212))
    assert areas.ravel().tolist() == pytest.approx(
        [3880890.96, 5421391.02, 4565734.62, 0, 2511309.27, 4851652.56, 4565803.99, 1141364.90], abs=0.05
    )


def test_batch_offline_replay_equivalence_and_no_clobber(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    inputs = (_site(tmp_path / "A.gpkg"), _site(tmp_path / "B.gpkg", 10000))
    requests = _mock_arr(monkeypatch)
    config = _config(tmp_path, inputs)
    plan = prepare_batch(config)
    assert not config.output.exists()
    assert not config.cache.exists()
    assert run_batch(plan)
    assert len(requests) == 2
    assert requests[0]["lon_coord"] == plan.catchments[0].longitude
    assert requests[0]["lat_coord"] == plan.catchments[0].latitude
    assert len(list(config.cache.glob("*.json"))) == 2
    manifest = json.loads((config.output / "qa/manifest.json").read_text(encoding="utf-8"))
    assert manifest["requested_events"] == manifest["generated_events"] == 12
    assert set(manifest["files"]) == set(manifest["sha256"]) | {"qa/manifest.json"}
    assert manifest["sha256"] == {
        file.relative_to(config.output).as_posix(): hashlib.sha256(file.read_bytes()).hexdigest()
        for file in config.output.rglob("*")
        if file.is_file() and file != config.output / "qa/manifest.json"
    }
    assert manifest["configuration"]["output"] == str(config.output)
    assert manifest["arf_override"] is None
    csv_path = config.output / "rainfall_gross/A/A.csv"
    curve = curve_from_arr_response(
        read_arr_response(FIXTURES / "baseline.json"), "1%", source="retained", area_km2=plan.areas["A"]
    )
    expected = generate_storm(
        curve, 60, timestep_min=5, loading="FL", losses=EventLosses(LossSpec(12, continuing_loss_mm_per_hour=2))
    )
    with csv_path.open(newline="", encoding="utf-8") as stream:
        data = list(csv.DictReader(stream))
    values = [float(row[plan.events[0].name]) for row in data if row[plan.events[0].name]]
    assert values == pytest.approx([0.0, *expected.gross_mm, 0.0])
    replay = replace(config, output=tmp_path / "replay", allow_network=False, max_requests=0)
    assert run_batch(prepare_batch(replay))
    assert len(requests) == 2
    assert csv_path.read_bytes() == (replay.output / "rainfall_gross/A/A.csv").read_bytes()
    if "manifest.json" in column_bundle_files({"A": {}}):
        relative = Path("rainfall_gross/A/manifest.json")
        bundle = (config.output / relative).read_bytes()
        assert bundle == (replay.output / relative).read_bytes()
        provenance = json.loads(bundle)["rainfall_provenance"]
        file = provenance["files"]["A.csv"]
        assert file["sha256"] == manifest["sha256"]["rainfall_gross/A/A.csv"]
        identity = file["columns"][plan.events[0].name]
        curve = provenance["curves"][provenance["events"][identity["evidence"]]["curve"]]
        response = manifest["responses"][0]
        assert curve["source_sha256"] == response["sha256"]
        assert curve["source_version"] == response["source_version"] == "synthetic-arr"
        assert curve["retrieved_utc"] == response["retrieved_utc"]
        site = plan.catchments[0]
        assert curve["location"] == {
            "latitude": site.latitude,
            "longitude": site.longitude,
            "crs": site.request_crs,
            "role": "centroid",
            "geometry_sha256": hashlib.sha256(site.geometry.wkb).hexdigest(),
        }
        _review_exported_inventory(tmp_path, config.output, curve)
    with pytest.raises(FileExistsError):
        prepare_batch(replay)
    receipt = next(config.cache.glob("*.json"))
    bad: dict[str, Any] = json.loads(receipt.read_text(encoding="utf-8"))
    bad["response"]["title"] = "tampered"
    receipt.write_text(json.dumps(bad), encoding="utf-8")
    with pytest.raises(ValueError, match="hash mismatch"):
        run_batch(prepare_batch(replace(replay, output=tmp_path / "tamper")))


@pytest.mark.parametrize("status", [403, 429])
def test_request_identity_and_provider_stop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int) -> None:
    config = _config(tmp_path, (_site(tmp_path / "A.gpkg"), _site(tmp_path / "B.gpkg", 10000)))
    plan = prepare_batch(config)
    c = plan.catchments[0]
    request = point_request(c, "1%", 60, (2050, "SSP2"), "test")
    assert request.key == point_request(c, "5%", 180, (2090, "SSP5"), "test").key
    assert request.key != point_request(c, "1%", 60, None, "test").key
    with pytest.raises(ValueError, match="cache miss"):
        ArrPointCache(config.cache).acquire(request, allow_network=False)
    requests = _mock_arr(monkeypatch, fail_status=status)
    assert not run_batch(plan)
    assert len(requests) == 1
    assert not (config.output / "rainfall_gross").exists()
    manifest = json.loads((config.output / "qa/manifest.json").read_text(encoding="utf-8"))
    assert manifest["status"] == "failed"
    assert "qa/failed_events.csv" in manifest["sha256"]
    assert not any(name.startswith("rainfall_") for name in manifest["files"])
    assert manifest["generated_events"] == 0


def test_combined_controls_and_different_losses(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    inputs = (_site(tmp_path / "A.gpkg"), _site(tmp_path / "B.gpkg", 10000))
    _mock_arr(monkeypatch)
    config = replace(_config(tmp_path, inputs), mode="combined", workbook=False)
    plan = prepare_batch(config)
    assert run_batch(plan)
    pytuflow = import_module("pytuflow")
    batch = import_module("pytuflow.batch_validation")
    validation = import_module("pytuflow.validation")
    for kind in config.kinds:
        folder = config.output / f"rainfall_{kind}"
        if "manifest.json" in column_bundle_files({"A": {}, "B": {}}):
            provenance = json.loads((folder / "manifest.json").read_bytes())["rainfall_provenance"]
            assert set(provenance["files"]) == {"A.csv", "B.csv"}
            assert len(provenance["curves"]) == len(plan.catchments)
            for site in plan.catchments:
                filename = f"{site.identity}.csv"
                file = provenance["files"][filename]
                assert file["sha256"] == hashlib.sha256((folder / filename).read_bytes()).hexdigest()
                assert set(file["columns"]) == {event.name for event in plan.events}
                for event in plan.events:
                    identity = file["columns"][event.name]
                    assert identity["event"] == event.name
                    evidence = provenance["events"][identity["evidence"]]
                    assert evidence["rainfall_kind"] == kind
                    assert evidence["losses_applied"] is (kind == "excess")
                    curve = provenance["curves"][evidence["curve"]]
                    assert curve["location"]["longitude"] == site.longitude
        tcf = folder / "model.tcf"
        tcf.write_text("BC Event File == Event_File.tef\nBC Database == bc_dbase.csv\n", encoding="utf-8")
        model = pytuflow.TCF(tcf)
        flags = [{"e1": event.name} for event in plan.events]
        report = batch.validate_batch_inputs(
            model,
            flags,
            options=validation.ValidationOptions(
                check_bc_csv_headers=True, check_raster_metadata=False, check_crs=False
            ),
        )
        assert report.passed, report.issues
        for event in plan.events:
            for boundary in ("A", "B"):
                frame = model.context({"e1": event.name}).bc_dbase().value(boundary)
                assert list(frame.columns) == [event.name]
                assert fsum(frame[event.name].dropna()) > 0
    differing = replace(
        config,
        output=tmp_path / "different",
        catchment_overrides={"B": {"losses": {"spec": {"initial_loss_mm": 20, "continuing_loss_mm_per_hour": 2}}}},
    )
    assert not run_batch(prepare_batch(differing))
    assert not (differing.output / "rainfall_gross").exists()
    excess = replace(differing, output=tmp_path / "excess", kinds=("excess",))
    assert run_batch(prepare_batch(excess))
    assert "Set Variable IL_RF == 0.0" in (excess.output / "rainfall_excess/rainfall_losses.trd").read_text()


def test_15_catchment_acceptance(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    inputs = tuple(_site(tmp_path / f"C{i:02d}.gpkg", i * 3000) for i in range(1, 16))
    requests = _mock_arr(monkeypatch)
    config = replace(
        _config(tmp_path, inputs),
        aeps=("50%", "20%", "10%", "5%", "2%", "1%", "0.5%", "0.2%"),
        durations=(60, 180, 360, 720, 1440, 4320),
        climate_scenarios=((2050, "SSP2"),),
        kinds=("gross",),
    )
    plan = prepare_batch(config)
    assert len(plan.events) == 288
    assert run_batch(plan)
    assert len(requests) == 30
    manifest = json.loads((config.output / "qa/manifest.json").read_text(encoding="utf-8"))
    assert manifest["generated_events"] == 4320
    workbook = load_workbook(config.output / "qa/nested_storm_summary.xlsx", read_only=True)
    try:
        assert workbook["Catchment inventory"].max_row == 16
        assert workbook["Event summary"].max_row == 4321
        assert workbook["Failed events"].max_row == 1
    finally:
        workbook.close()
    with (config.output / "qa/event_summary.csv").open(newline="", encoding="utf-8") as stream:
        qa_rows = {(row["Catchment"], row["Event"]): row for row in csv.DictReader(stream)}
    assert len(qa_rows) == 4320
    for c in plan.catchments:
        with (config.output / f"rainfall_gross/{c.identity}/{c.identity}.csv").open(
            newline="", encoding="utf-8"
        ) as stream:
            reader = csv.reader(stream)
            header = next(reader)
            columns = list(zip(*reader, strict=True))
        assert header == ["Time", *(e.name for e in plan.events)]
        for event, values in zip(plan.events, columns[1:], strict=True):
            numeric = [float(value) for value in values if value]
            assert numeric[0] == numeric[-1] == 0
            assert fsum(numeric) == pytest.approx(float(qa_rows[c.identity, event.name]["Gross mm"]), abs=1e-8)


def test_preflight_and_minimum_timestep_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config = _config(tmp_path, (_site(tmp_path / "A.gpkg"),))
    requests = _mock_arr(monkeypatch)
    with pytest.raises(ValueError, match="matches no"):
        prepare_batch(replace(config, event_loss_overrides=({"aep": "10%", "losses": {}},)))
    with pytest.raises(ValueError, match="explicit project losses"):
        prepare_batch(replace(config, losses={}))
    with pytest.raises(ValueError, match="cache misses"):
        run_batch(prepare_batch(replace(config, allow_network=False)))
    assert not requests
    assert not config.output.exists()
    assert not config.cache.exists()
    assert not run_batch(prepare_batch(replace(config, timestep=1)))
    assert len(requests) == 1
    assert not (config.output / "rainfall_gross").exists()
    failures = (config.output / "qa/failed_events.csv").read_text(encoding="utf-8")
    assert failures.count("Minimum supported timestep is 5 min") == 6


def test_loss_and_arf_overrides(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config = _config(tmp_path, (_site(tmp_path / "A.gpkg"),))
    _mock_arr(monkeypatch)
    config = replace(
        config,
        climate_scenarios=((2050, "SSP2"),),
        apply_arf=False,
        catchment_overrides={"A": {"area_km2": 8.0}},
        event_loss_overrides=(
            {
                "aep": "1%",
                "duration": 60,
                "scenario": "BASE",
                "losses": {"spec": {"initial_loss_mm": 25, "continuing_loss_mm_per_hour": 3}},
            },
            {"scenario": "2050_SSP2", "losses": {"arr_climate_loss_factors": True}},
        ),
    )
    plan = prepare_batch(config)
    assert plan.areas["A"] == 8
    assert run_batch(plan)
    manifest = json.loads((config.output / "qa/manifest.json").read_text(encoding="utf-8"))
    assert manifest["arf_override"] == 1.0
    with (config.output / "qa/event_summary.csv").open(newline="", encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    assert len(rows) == 12
    assert all(float(row["ARF"]) == 1 for row in rows)
    base = next(row for row in rows if row["Duration min"] == "60" and row["Scenario"] == "BASE")
    assert float(base["IL mm"]) == 25
    assert float(base["CL mm/h"]) == 3
    climate = next(row for row in rows if row["Scenario"] == "2050_SSP2")
    assert float(climate["IL mm"]) == pytest.approx(12 * 1.03)
    assert float(climate["CL mm/h"]) == pytest.approx(2 * 1.06)


@pytest.mark.parametrize(("flags", "apply_arf"), [((), False), (("--apply-arf",), True), (("--no-apply-arf",), False)])
def test_batch_wrapper_arf_options(flags: tuple[str, ...], apply_arf: bool) -> None:
    parser = run_path(str(WRAPPER))["_parser"]([])
    assert parser.parse_args(flags).apply_arf is apply_arf


def test_optional_plot_is_headless(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config = replace(
        _config(tmp_path, (_site(tmp_path / "A.gpkg"),)),
        durations=(60,),
        loadings=("FL",),
        kinds=("gross",),
        plots=True,
        workbook=False,
    )
    _mock_arr(monkeypatch)
    plan = prepare_batch(config)
    assert run_batch(plan)
    plots = list((config.output / "plots").glob("*.png"))
    assert len(plots) == 1
    assert plots[0].read_bytes().startswith(b"\x89PNG\r\n\x1a\n")


def test_reserved_boundary_name(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="Unsafe"):
        prepare_batch(_config(tmp_path, (_site(tmp_path / "BC_dBase.gpkg"),)))
    with pytest.raises(ValueError, match="reserved"):
        validate_column_bundle({"bc_dbase": {}}, kind="gross")


@pytest.mark.parametrize("sampling", ["centroid", "polygon"])
def test_wa_batch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sampling: str) -> None:
    h5py = pytest.importorskip("h5py")
    path = tmp_path / datapack_ifd.RELATIVE
    path.parent.mkdir(parents=True)
    with h5py.File(path, "w") as dataset:
        status = dataset.create_dataset("acquisition_status", (352, 212), dtype="uint8")
        status[350, 210:212] = 1
        for divisor, count in ((1, 1), (10, 1), (100, 1), (1000, 519)):
            dataset.create_dataset(f"probability_token_divisor_{divisor}", data=[f"{divisor:05d}".encode()] * count)
            dataset.create_dataset(
                f"duration_minutes_divisor_{divisor}", data=[5, 30, 60, *range(61, 577)] if divisor == 1000 else [60]
            )
        grid = dataset.create_dataset("rainfall_depth_divisor_1000", (3, 352, 212), dtype="uint16")
        grid.attrs["_FillValue"] = 65535
        grid.attrs["scale_factor"] = 0.001
        grid[:, 350, 210:212] = [[4000, 8000], [8000, 16000], [10000, 20000]]
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    monkeypatch.setattr(datapack_ifd, "SHA256", digest)
    entry = {"schema": "bom.ifd.wa.2016.netcdf-v1", "format": "netcdf", "path": datapack_ifd.RELATIVE, "sha256": digest}
    (tmp_path / "datapack-v1.2.json").write_text(
        json.dumps({"tag": "v1.2.0", "datasets": {datapack_ifd.RESOURCE: entry}}), encoding="utf-8"
    )
    polygon = box(118.005, -22.27, 118.035, -22.255)
    source = tmp_path / "A.gpkg"
    _write_layer(source, [(polygon, 1, "A")], crs="EPSG:4283")
    output = tmp_path / "out"
    args = [
        "--catchment-files",
        str(source),
        "--wa-root",
        str(tmp_path),
        "--wa-tokens",
        "01000",
        "--wa-sampling",
        sampling,
        "--durations-min",
        "60",
        "--losses",
        json.dumps({"spec": {"initial_loss_mm": 0, "continuing_loss_mm_per_hour": 0}}),
        "--output",
        str(output),
        "--arr-cache",
        str(tmp_path / "cache"),
        "--write",
        "--export-excess",
    ]
    main = run_path(str(WRAPPER))["main"]
    assert main([*args, "--apply-arf"]) == 1
    assert main([*args, "--allow-network"]) == 1
    assert main([*args, "--aeps", "1%"]) == 1
    assert main([*args, "--durations-min", "15"]) == 1
    assert not output.exists()
    assert main(args) == 0
    assert not (tmp_path / "cache").exists()
    manifest = json.loads((output / "qa/manifest.json").read_bytes())
    assert manifest["responses"] == []
    curve = manifest["wa_curves"][0]["curve"]
    assert curve["aep"] == "01000"
    assert curve["evidence"]["sha256"] == digest
    assert curve["evidence"]["contributing_cells"] == (1 if sampling == "centroid" else 2)
    assert [a["duration_min"] for a in curve["anchors"]] == [5, 30, 60]
    with (output / "qa/event_summary.csv").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert len(rows) == 3
    for row in rows:
        assert row["AEP"] == ""
        assert row["WA token"] == "01000"
        assert row["Event"].startswith("WA_01000_")
        assert float(row["Gross mm"]) == pytest.approx(10 if sampling == "centroid" else 40 / 3, abs=0.001)
        assert row["Gross mm"] == row["Effective mm"]
        assert row["IFD year"] == "1990"
        assert bool(row["Polygon mean IFD mm"]) == (sampling == "polygon")


@pytest.mark.parametrize("cells", [1, 100])
def test_wa_aligned_footprint_preserves_native_window(tmp_path: Path, cells: int) -> None:
    footprint = box(118, -22.275, 118.025, -22.25) if cells == 1 else box(118, -25, 120.5, -22.5)
    path = tmp_path / "aligned.gpkg"
    _write_layer(path, [(footprint, 1, "A")], crs="EPSG:4283")
    site = read_catchments((CatchmentInput(path),), request_crs="EPSG:4283")[0]
    assert site.geometry.bounds == footprint.bounds
    rows, cols, areas = datapack_ifd.native_window(site.geometry)
    assert rows.stop - rows.start == cells
    assert cols.stop - cols.start == cells
    assert areas.shape == (cells, cells)
    assert (areas > 0).all()


@pytest.mark.parametrize("selector", ["--catchment-files", "--catchment-json", "--search-directories"])
def test_catchment_cli_preview(tmp_path: Path, selector: str, capsys: pytest.CaptureFixture[str]) -> None:
    first = tmp_path / "2d_code_A.gpkg"
    _site(first)
    _site(tmp_path / "2d_code_B.gpkg", 3000)
    value = {
        "--catchment-files": str(first),
        "--catchment-json": json.dumps([{"path": str(first), "catchment_id": "site"}]),
        "--search-directories": str(tmp_path),
    }[selector]
    output = tmp_path / "preview"
    args = [
        selector,
        value,
        "--arr-request-crs",
        "EPSG:4326",
        "--aeps",
        "1%",
        "--durations-min",
        "60",
        "--loading-patterns",
        "FL",
        "--losses",
        json.dumps({"spec": {"initial_loss_mm": 0, "continuing_loss_mm_per_hour": 0}}),
        "--output",
        str(output),
        "--no-write",
        "--no-allow-network",
    ]
    assert run_path(str(WRAPPER))["main"](args) == 0
    count = 2 if selector == "--search-directories" else 1
    assert f"{count} catchments x 1 events = {count} rainfall series" in capsys.readouterr().out
    assert not output.exists()


@pytest.mark.parametrize("failure", ["workbook", "omitted", "publish"])
def test_batch_late_failure_preserves_cache_and_allows_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    requests = _mock_arr(monkeypatch)
    config = _config(tmp_path, (_site(tmp_path / "A.gpkg"),))
    plan = prepare_batch(config)

    def fail_workbook(*_args: Any, **_kwargs: Any) -> None:
        assert not config.output.exists()
        if failure == "workbook":
            msg = "simulated late Excel write failure"
            raise OSError(msg)
        if failure == "publish":
            config.output.mkdir()
            (config.output / "other.txt").write_text("other writer", encoding="utf-8")
            original(*_args, **_kwargs)

    with monkeypatch.context() as patch:
        original = ExcelExporter.export_dataframes
        patch.setattr(ExcelExporter, "export_dataframes", fail_workbook)
        with pytest.raises(OSError):
            run_batch(plan)
    assert not list(tmp_path.glob(".ryan-stage-*"))
    if failure == "publish":
        assert list(config.output.iterdir()) == [config.output / "other.txt"]
        assert (config.output / "other.txt").read_text(encoding="utf-8") == "other writer"
        config = replace(config, output=tmp_path / "retry")
    else:
        assert not config.output.exists()
    assert run_batch(prepare_batch(replace(config, allow_network=False, max_requests=0)))
    assert len(requests) == 1


def test_cache_cannot_enter_output_through_parent_segments(tmp_path: Path) -> None:
    config = _config(tmp_path, (_site(tmp_path / "A.gpkg"),))
    with pytest.raises(ValueError, match="persistent cache"):
        prepare_batch(replace(config, cache=tmp_path / "other" / ".." / "output" / "cache"))
    assert not config.output.exists()


def _review_exported_inventory(root: Path, output: Path, curve: dict[str, Any]) -> None:
    location = curve["location"]
    x, y = location["longitude"], location["latitude"]
    layer = RegionLayer("ARFParams.Zone", root / "bands.gpkg", "bands", "zone")
    with fiona.open(
        layer.path,
        "w",
        driver="GPKG",
        layer=layer.layer,
        crs=location["crs"],
        schema={"geometry": "Polygon", "properties": {"zone": "str"}},
    ) as stream:
        for zone, west, east in (("West", x - 1, x), ("East", x, x + 1)):
            stream.write({"properties": {"zone": zone}, "geometry": mapping(box(west, y - 1, east, y + 1))})
    inventory = output / "catchment_inventory.gpkg"
    changed: dict[str, object] = {**curve, "location": {**location, "geometry_sha256": "0" * 64}}
    result, stale = review_regions({"real": curve, "changed": changed}, [layer], inventory)
    assert result.footprint is not None, result.footprint_diagnostic
    assert result.footprint.name == "A"
    assert result.footprint.status == "crossing"
    assert len(result.footprint.shares) == 2
    assert sum(part.percent for part in result.footprint.shares) == pytest.approx(100, abs=0.01)
    assert stale.footprint is None
    assert "SHA-256" in str(stale.footprint_diagnostic)
    assert stale.regions == result.regions
