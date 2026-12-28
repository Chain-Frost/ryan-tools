import json
from contextlib import nullcontext
from dataclasses import replace
from datetime import date
from hashlib import sha256
from math import log
from pathlib import Path
from types import SimpleNamespace

import pytest

from ryan_library.functions.hydrology.rainfall_inputs import Event, IFDRow, Location, Receipt, climatology
from ryan_library.functions.hydrology.rainfall_inputs.climatology import (
    MARContext,
    qualify_point_mar,
    read_mar_catchment,
)
from ryan_library.functions.hydrology.rainfall_inputs.legacy_arr87 import (
    ARR87Curve,
    ARR87MasterInputs,
    qualify_arr87_curves,
    qualify_arr87_master_inputs,
)

AS_OF = date(2026, 12, 3)
NODE = Location(-30.0, 120.0, "EPSG:4283", "point")
CURVE = ARR87Curve(100, (3.948788, -0.66752, -0.041531, 0.0086465, 0.001164, -0.00024334, -0.000033721))
EVENT = Event(6, 100, "ARI_year")
STATION = MARContext(
    "published annual mean",
    "period-of-record",
    "synthetic-v1",
    "mm",
    1898,
    2020,
    "station_available_record",
    "station",
    NODE,
    "012046",
)


def receipt(path: Path, context: MARContext = STATION) -> Receipt:
    return Receipt(
        "MAR",
        context.source_key,
        context.data_version,
        context.provider_version,
        "https://example.invalid",
        "synthetic",
        context.location,
        AS_OF,
        AS_OF,
        sha256(path.read_bytes()).hexdigest(),
        "test",
        ("synthetic",),
        context.source_unit,
        True,
    )


def legacy_receipt(path: Path) -> Receipt:
    return replace(
        receipt(path),
        dataset="ARR1987_polynomial",
        source_key="BoM ARR87 coefficients",
        data_version="ARR1987",
        units="ln(mm/h) coefficients A-G; ln(hours)",
    )


def test_bathurst_polynomial_against_published_unrounded_example() -> None:
    # BoM technical help publishes the unrounded I and rounds it to 182.
    # The printed reference has nine decimal places.
    assert CURVE.intensity(EVENT) == pytest.approx(181.908588514, abs=5e-10, rel=0)
    assert CURVE.intensity(Event(60, 100, "ARI_year")) == pytest.approx(51.8724593, rel=1e-5)
    # T=1 h -> I = exp(A); coefficient order and units independently checked.
    assert round(CURVE.intensity(EVENT)) == 182


@pytest.mark.parametrize(
    "event",
    [Event(4, 100, "ARI_year"), Event(4321, 100, "ARI_year"), Event(6, 1, "AEP_percent"), Event(6, 50, "ARI_year")],
)
def test_legacy_event_gates(event: Event) -> None:
    with pytest.raises(ValueError):
        CURVE.intensity(event)


@pytest.mark.parametrize("coefficients", [(1.0,) * 6, (float("nan"),) * 7, (1000.0,) + (0.0,) * 6])
def test_invalid_curves(coefficients: tuple[float, ...]) -> None:
    with pytest.raises(ValueError):
        ARR87Curve(100, coefficients).intensity(EVENT)


def test_legacy_node_and_exact_receipt(tmp_path: Path) -> None:
    path = tmp_path / "saved.txt"
    path.write_text("synthetic coefficient export")
    r = legacy_receipt(path)
    requested = Location(-30.008, 120.005, "EPSG:4283", "centroid")
    result = qualify_arr87_curves(
        [CURVE],
        r,
        path,
        requested=requested,
        events=[EVENT],
        required_provider_version="synthetic-v1",
        as_of=AS_OF,
        max_age_days=0,
    )
    assert result.requested == requested
    assert result.receipt.location == NODE
    assert result.rows[0].depth_mm == pytest.approx(18.1908588514, abs=5e-10, rel=0)
    for loc in (
        Location(-30.0125, 120, "EPSG:4283", "point"),
        Location(-30.013, 120, "EPSG:4283", "point"),
        Location(-30, 120, "EPSG:4326", "point"),
    ):
        with pytest.raises(ValueError):
            qualify_arr87_curves(
                [CURVE],
                r,
                path,
                requested=loc,
                events=[EVENT],
                required_provider_version="synthetic-v1",
                as_of=AS_OF,
                max_age_days=0,
            )
    for curves, events in (
        ([CURVE, CURVE], [EVENT]),
        ([CURVE], [EVENT, EVENT]),
        ([CURVE], [Event(60, 50, "ARI_year")]),
    ):
        with pytest.raises(ValueError):
            qualify_arr87_curves(
                curves,
                r,
                path,
                requested=requested,
                events=events,
                required_provider_version="synthetic-v1",
                as_of=AS_OF,
                max_age_days=0,
            )


def test_station_mar_keeps_record_identity(tmp_path: Path) -> None:
    path = tmp_path / "station.txt"
    path.write_text("synthetic station statistic")
    r = receipt(path)

    def run(context: MARContext, value: float = 236.4, years: float | None = 116, r: Receipt = r):
        return qualify_point_mar(
            value,
            r,
            path,
            actual=STATION,
            required=context,
            station_years_equivalent=years,
            as_of=AS_OF,
            max_age_days=0,
        )

    result = run(STATION)
    assert result.mean_annual_rainfall_mm_per_year == 236.4
    assert result.context.station_id == "012046"
    assert result.station_years_equivalent == 116
    for other in (
        replace(STATION, first_year=1991),
        replace(STATION, station_id="012045"),
        replace(STATION, source_unit="mm/year"),
    ):
        with pytest.raises(ValueError):
            run(other)
    for value in (-1, float("nan"), float("inf")):
        with pytest.raises(ValueError):
            run(STATION, value=value)
    for years in (None, 0, 124):
        with pytest.raises(ValueError):
            run(STATION, years=years)
    with pytest.raises(ValueError):
        run(STATION, r=replace(r, units="mm/h"))
    path.write_text("different bytes")
    with pytest.raises(ValueError, match="SHA-256"):
        run(STATION)


def test_station_is_not_catchment() -> None:
    with pytest.raises(ValueError):
        replace(STATION, spatial_basis="catchment_mean")
    with pytest.raises(ValueError):
        replace(STATION, spatial_basis="grid_point")


def test_grid_receipt_and_missing_optional_reader(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    geometry = tmp_path / "catchment.gpkg"
    geometry.write_bytes(b"synthetic geometry")
    grid = tmp_path / "mar.tif"
    grid.write_bytes(b"synthetic raster")
    loc = Location(-30, 120, "EPSG:4283", "catchment", sha256(geometry.read_bytes()).hexdigest())
    ctx = MARContext(
        "MAR grid",
        "1991-2020",
        "synthetic-v1",
        "mm/year",
        1991,
        2020,
        "fixed_calendar_years",
        "catchment_mean",
        loc,
        geometry_layer="catchment",
    )
    r = receipt(grid, ctx)

    def run():
        return read_mar_catchment(grid, geometry, r, actual=ctx, required=ctx, as_of=AS_OF, max_age_days=0)

    def absent(name: str) -> SimpleNamespace:
        raise ImportError(name)

    monkeypatch.setattr(climatology, "import_module", absent)
    with pytest.raises(RuntimeError, match="approved Ryan Tools"):
        run()
    sibling = tmp_path / "mar.tif.msk"
    sibling.write_bytes(b"external mask")
    with pytest.raises(ValueError, match="sidecars"):
        run()
    sibling.unlink()
    geometry.write_bytes(b"different bytes")
    with pytest.raises(ValueError, match="geometry SHA-256"):
        run()


def test_legacy_master_chart_values_remain_distinct(tmp_path: Path) -> None:
    # Synthetic values, not a real catchment.
    rows = tuple(
        IFDRow(Event(d, a, "ARI_year"), v, "mm/h")
        for (d, a, v) in (
            (60, 2, 30),
            (720, 2, 5),
            (4320, 2, 1),
            (60, 50, 70),
            (720, 50, 15),
            (4320, 50, 3),
        )
    )
    inputs = ARR87MasterInputs(rows, -0.1, 4.5, 15.0)
    path = tmp_path / "raw.txt"
    path.write_text("synthetic master values")
    r = replace(
        legacy_receipt(path),
        dataset="ARR1987_master_inputs",
        source_key="BoM ARR87 raw data",
        units="mm/h; skew,F2,F50 dimensionless",
    )
    assert (
        qualify_arr87_master_inputs(
            inputs, r, path, requested=NODE, required_provider_version="synthetic-v1", as_of=AS_OF, max_age_days=0
        ).inputs
        == inputs
    )
    with pytest.raises(ValueError):
        replace(inputs, intensities=rows[:-1])
    with pytest.raises(ValueError):
        replace(inputs, intensities=(*rows[:-1], IFDRow(Event(4320, 2, "AEP_percent"), 3, "mm/h")))
    with pytest.raises(ValueError):
        replace(inputs, intensities=(*rows[:-1], IFDRow(rows[-1].event, 216, "mm")))
    with pytest.raises(ValueError):
        replace(inputs, f2=-1)
    with pytest.raises(ValueError):
        qualify_arr87_master_inputs(
            inputs,
            legacy_receipt(path),
            path,
            requested=NODE,
            required_provider_version="synthetic-v1",
            as_of=AS_OF,
            max_age_days=0,
        )


def test_short_station_record_warning_and_unversioned_gate(tmp_path: Path) -> None:
    path = tmp_path / "station.txt"
    path.write_text("synthetic annual statistic")
    r = receipt(path)
    short = qualify_point_mar(
        200, r, path, actual=STATION, required=STATION, as_of=AS_OF, max_age_days=0, station_years_equivalent=29
    )
    assert short.warnings
    unknown = replace(STATION, provider_version="unversioned")
    with pytest.raises(ValueError, match="reference-only"):
        qualify_point_mar(
            200,
            replace(r, provider_version="unversioned"),
            path,
            actual=unknown,
            required=unknown,
            as_of=AS_OF,
            max_age_days=0,
            station_years_equivalent=116,
        )


@pytest.mark.parametrize(("driver", "feature_count"), [("GPKG", 0), ("GPKG", 2), ("ESRI Shapefile", 1), ("GPKG", 1)])
def test_mar_requires_single_catchment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, driver: str, feature_count: int
) -> None:
    geometry = tmp_path / "catchment.gpkg"
    geometry.write_bytes(b"synthetic geometry")
    grid = tmp_path / "mar.tif"
    grid.write_bytes(b"synthetic raster")
    location = Location(-30, 120, "EPSG:4283", "catchment", sha256(geometry.read_bytes()).hexdigest())
    context = MARContext(
        "MAR grid",
        "1991-2020",
        "synthetic-v1",
        "mm/year",
        1991,
        2020,
        "fixed_calendar_years",
        "catchment_mean",
        location,
        geometry_layer="catchment",
    )

    class Collection:
        def __init__(self) -> None:
            self.driver = driver

        def __len__(self) -> int:
            return feature_count

    def open_geometry(path: Path, *, layer: str) -> nullcontext[Collection]:
        assert path == geometry
        assert layer == "catchment"
        return nullcontext(Collection())

    def open_raster(path: Path) -> None:
        assert path == grid
        msg = "single-feature gate passed; raster reached"
        raise RuntimeError(msg)

    def fake_import(name: str) -> SimpleNamespace:
        if name == "fiona":
            return SimpleNamespace(open=open_geometry)
        if name == "rasterio":
            return SimpleNamespace(open=open_raster)
        return SimpleNamespace()

    monkeypatch.setattr(climatology, "import_module", fake_import)
    if driver == "GPKG" and feature_count == 1:
        with pytest.raises(RuntimeError, match="single-feature gate passed"):
            read_mar_catchment(
                grid, geometry, receipt(grid, context), actual=context, required=context, as_of=AS_OF, max_age_days=0
            )
    else:
        with pytest.raises(ValueError, match="exactly one catchment"):
            read_mar_catchment(
                grid, geometry, receipt(grid, context), actual=context, required=context, as_of=AS_OF, max_age_days=0
            )


def test_mar_manifest_records_source_period_status_and_no_overwrite(tmp_path: Path) -> None:
    source = tmp_path / "station.txt"
    source.write_text("synthetic annual mean", encoding="utf-8")
    r = receipt(source)
    result = qualify_point_mar(
        236.4,
        r,
        source,
        actual=STATION,
        required=STATION,
        as_of=AS_OF,
        max_age_days=0,
        station_years_equivalent=29,
        reference_only=True,
    )
    path = tmp_path / "mar.json"
    digest = result.write_manifest(path)
    assert digest == sha256(path.read_bytes()).hexdigest()
    assert digest == result.write_manifest(tmp_path / "copy.json")
    evidence = json.loads(path.read_bytes())
    assert evidence["schema"] == "mar-result-v1"
    assert evidence["status"] == "reference_only"
    assert evidence["reference_only"] is True
    assert evidence["context"]["first_year"] == 1898
    assert evidence["context"]["last_year"] == 2020
    assert evidence["context"]["spatial_basis"] == "station"
    assert evidence["context"]["station_id"] == "012046"
    assert evidence["receipt"]["raw_sha256"] == r.raw_sha256
    assert evidence["receipt"]["retrieved_on"] == AS_OF.isoformat()
    assert evidence["station_years_equivalent"] == 29
    assert evidence["mean_annual_rainfall_mm_per_year"] == 236.4
    assert evidence["catchment_area_m2"] is None
    assert evidence["extraction_method"] == "declared_source_statistic"
    assert evidence["warnings"] == list(result.warnings)
    assert str(source) not in path.read_text(encoding="utf-8")
    with pytest.raises(FileExistsError):
        result.write_manifest(path)
    assert digest == sha256(path.read_bytes()).hexdigest()


@pytest.mark.parametrize("reference_only", [False, True])
def test_fixed_arr87_manifest_preserves_wheatbelt_event_basis(tmp_path: Path, reference_only: bool) -> None:
    # Synthetic curves ln(I) = ln(ARI) - ln(T). Independent result D = ARI mm,
    # not a source regression or a real Wheatbelt design rainfall estimate.
    aris = (2, 5, 10, 20, 50)
    curves = tuple(ARR87Curve(ari, (log(ari), -1, 0, 0, 0, 0, 0)) for ari in aris)
    events = (*(Event(720, ari, "ARI_year") for ari in aris), Event(1440, 50, "ARI_year"))
    raw = tmp_path / "coefficients.txt"
    raw.write_text("synthetic coefficient export", encoding="utf-8")
    r = legacy_receipt(raw)
    requested = Location(-30.008, 120.005, "EPSG:4283", "centroid")
    result = qualify_arr87_curves(
        curves,
        r,
        raw,
        requested=requested,
        events=events,
        required_provider_version="synthetic-v1",
        as_of=AS_OF,
        max_age_days=0,
        reference_only=reference_only,
    )
    path = tmp_path / "fixed.json"
    digest = result.write_manifest(path)
    assert digest == sha256(path.read_bytes()).hexdigest()
    assert digest == result.write_manifest(tmp_path / "copy.json")
    evidence = json.loads(path.read_bytes())
    assert evidence["schema"] == "arr1987-fixed-curve-v1"
    assert evidence["product"] == "ARR1987"
    assert evidence["frequency_kind"] == "ARI_year"
    assert evidence["spatial_basis"] == "point"
    assert evidence["climate_adjusted"] is False
    assert evidence["arf_adjusted"] is False
    assert evidence["requested"]["role"] == "centroid"
    assert evidence["requested"]["latitude"] == requested.latitude
    assert evidence["receipt"]["location"]["latitude"] == NODE.latitude
    assert evidence["receipt"]["location"]["role"] == "point"
    assert evidence["receipt"]["raw_sha256"] == r.raw_sha256
    assert evidence["reference_only"] is reference_only
    assert evidence["status"] == result.status
    assert evidence["status"] == (
        "reference_only" if reference_only else "input_checks_passed_not_engineering_approved"
    )
    assert len(evidence["curves"]) == 5
    assert len(evidence["records"]) == 6
    for event, record in zip(events, evidence["records"], strict=True):
        assert record["event"]["duration_min"] == event.duration_min
        assert record["event"]["frequency"] == event.frequency
        assert record["event"]["frequency_kind"] == "ARI_year"
        assert record["original_unit"] == "mm/h"
        assert record["depth_mm"] == pytest.approx(event.frequency, rel=1e-12)
        assert record["intensity_mm_per_hour"] == pytest.approx(event.frequency / (event.duration_min / 60), rel=1e-12)
    with pytest.raises(FileExistsError):
        result.write_manifest(path)
    assert digest == sha256(path.read_bytes()).hexdigest()


def test_fixed_arr87_rejects_nonfinite_normalized_depth(tmp_path: Path) -> None:
    raw = tmp_path / "coefficients.txt"
    raw.write_text("synthetic invalid curve", encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid normalized ARR87 depth"):
        qualify_arr87_curves(
            [ARR87Curve(50, (708, 0, 0, 0, 0, 0, 0))],
            legacy_receipt(raw),
            raw,
            requested=NODE,
            events=[Event(4320, 50, "ARI_year")],
            required_provider_version="synthetic-v1",
            as_of=AS_OF,
            max_age_days=0,
        )
