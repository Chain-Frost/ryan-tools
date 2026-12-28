from dataclasses import replace
from datetime import date
from hashlib import sha256
from pathlib import Path

import pytest
from ryan_hydrology.functions.hydrology.rainfall_inputs import bom_grid

from ryan_library.functions.hydrology.rainfall_inputs import (
    Event,
    IFDContext,
    IFDRow,
    Location,
    Receipt,
)
from ryan_library.functions.hydrology.rainfall_inputs.bom_grid import (
    SOURCE_KEY,
    SYSTEM,
    NativeGridRegistration,
    NativeGridResult,
    NativeGridSource,
    read_bom_catchment_grids,
)

AS_OF = date(2026, 12, 3)
EVENTS = (Event(60, 1, "AEP_percent"), Event(120, 1, "AEP_percent"))
REG = NativeGridRegistration("-30.0125", "120.0125", 2, 2, "0.025", "EPSG:4283")


@pytest.fixture
def inputs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[list[NativeGridSource], IFDContext, Path, Path]:
    geometry = tmp_path / "synthetic.gpkg"
    geometry.write_bytes(b"synthetic geometry")
    projection = tmp_path / "projection.prj"
    projection.write_bytes(b"synthetic projection")
    monkeypatch.setattr(bom_grid, "PROJECTION_SHA256", sha256(projection.read_bytes()).hexdigest())
    loc = Location(-30.02, 120.02, "EPSG:4283", "catchment", sha256(geometry.read_bytes()).hexdigest())
    ctx = IFDContext("BoM2016", SOURCE_KEY, "2016", SYSTEM, "mm", "1961-1990", False, "catchment_mean_point_depth", loc)
    sources: list[NativeGridSource] = []
    for ev, name in zip(
        EVENTS, ("catchment_depth_60min_01000aep.txt.asc", "catchment_depth_120min_01000aep.txt.asc"), strict=True
    ):
        p = tmp_path / name
        p.write_bytes(f"synthetic event {ev.duration_min}".encode())
        receipt = Receipt(
            "IFD",
            SOURCE_KEY,
            "2016",
            SYSTEM,
            "https://www.bom.gov.au/water/designRainfalls/",
            "synthetic",
            loc,
            AS_OF,
            AS_OF,
            sha256(p.read_bytes()).hexdigest(),
            "synthetic boundary",
            ("Synthetic only",),
            "mm",
            True,
        )
        sources.append(NativeGridSource(ev, p, receipt))

    def read(
        ordered: tuple[NativeGridSource, ...],
        _geometry: Path,
        _layer: str,
        _capture: str,
    ) -> tuple[NativeGridRegistration, tuple[float, float, int], tuple[IFDRow, ...]]:
        assert _geometry == geometry
        assert _layer == "one"
        assert _capture == "synthetic-set"
        assert {r.event for r in ordered} == set(EVENTS)
        return (
            REG,
            (1500.0, 1500.0, 2),
            tuple(IFDRow(r.event, 60.0 if r.event.duration_min == 60 else 90.0, "mm") for r in ordered),
        )

    monkeypatch.setattr(bom_grid, "_read_grids", read)
    return sources, ctx, geometry, projection


def run(
    inputs: tuple[list[NativeGridSource], IFDContext, Path, Path],
    *,
    events: tuple[Event, ...] = EVENTS,
    as_of: date = AS_OF,
    reference_only: bool = False,
) -> NativeGridResult:
    sources, context, geom, proj = inputs
    return read_bom_catchment_grids(
        sources,
        context,
        events,
        capture_id="synthetic-set",
        projection_path=proj,
        geometry_path=geom,
        geometry_layer="one",
        geometry_provenance="Synthetic fixture, no project data",
        as_of=as_of,
        max_age_days=0,
        reference_only=reference_only,
    )


def test_exact_receipts_and_order(
    inputs: tuple[list[NativeGridSource], IFDContext, Path, Path],
    tmp_path: Path,
) -> None:
    result = run(inputs, events=EVENTS[::-1])
    assert [row.depth_mm for row in result.rows] == [90.0, 60.0]
    assert [row.intensity_mm_per_hour for row in result.rows] == [45.0, 60.0]
    assert result.receipts == tuple(x.receipt for x in inputs[0][::-1])
    assert result.manifest()["status"] == "input_checks_passed_not_engineering_approved"
    assert result.registration == REG
    evidence = tmp_path / "manifest.json"
    digest = result.write_manifest(evidence)
    assert sha256(evidence.read_bytes()).hexdigest() == digest
    assert digest == result.write_manifest(tmp_path / "copy.json")
    assert b'"catchment_mean_point_depth_mm": 90.0' in evidence.read_bytes()
    assert b'"catchment_depth_120min_01000aep.txt.asc"' in evidence.read_bytes()
    with pytest.raises(FileExistsError):
        result.write_manifest(evidence)


@pytest.mark.parametrize(
    "events",
    [
        (),
        (EVENTS[0], EVENTS[0]),
        (Event(60, 2, "ARI_year"),),
        (Event(60, 0.5, "EY"),),
        (Event(61, 1, "AEP_percent"),),
        (Event(60, 39.35, "AEP_percent"),),
        (EVENTS[0],),
    ],
)
def test_wrong_events(inputs: tuple[list[NativeGridSource], IFDContext, Path, Path], events: tuple[Event, ...]) -> None:
    with pytest.raises(ValueError):
        run(inputs, events=events)


def test_filename_and_duplicates(inputs: tuple[list[NativeGridSource], IFDContext, Path, Path]) -> None:
    sources, *_ = inputs
    original = sources[0]
    sources[0] = replace(original, path=sources[1].path)
    with pytest.raises(ValueError, match="filename"):
        run(inputs)
    sources[0] = original
    sources.append(original)
    with pytest.raises(ValueError, match="duplicate"):
        run(inputs)


@pytest.mark.parametrize("fault", ["units", "version", "location", "date", "hash"])
def test_receipt_rejected(inputs: tuple[list[NativeGridSource], IFDContext, Path, Path], fault: str) -> None:
    sources, *_ = inputs
    r = sources[0].receipt
    match = "receipt"
    if fault == "units":
        r = replace(r, units="mm/h")
    elif fault == "version":
        r = replace(r, data_version="wrong")
    elif fault == "location":
        r = replace(r, location=replace(r.location, latitude=-30.1))
    elif fault == "date":
        r = replace(r, retrieved_on=None)
        match = "Mixed capture dates"
    else:
        r = replace(r, raw_sha256="0" * 64)
        match = "SHA-256"
    sources[0] = replace(sources[0], receipt=r)
    with pytest.raises(ValueError, match=match):
        run(inputs)


def test_stale_only_reference(inputs: tuple[list[NativeGridSource], IFDContext, Path, Path]) -> None:
    later = date(2026, 12, 4)
    with pytest.raises(ValueError, match="Stale"):
        run(inputs, as_of=later)
    assert run(inputs, as_of=later, reference_only=True).manifest()["status"] == "reference_only"


def test_projection_geometry_and_sidecars(inputs: tuple[list[NativeGridSource], IFDContext, Path, Path]) -> None:
    sources, _, geometry, projection = inputs
    good = projection.read_bytes()
    projection.write_bytes(b"wrong datum")
    with pytest.raises(ValueError, match="projection"):
        run(inputs)
    projection.write_bytes(good)
    good = geometry.read_bytes()
    geometry.write_bytes(b"wrong geometry")
    with pytest.raises(ValueError, match="geometry SHA-256"):
        run(inputs)
    geometry.write_bytes(good)
    sources[0].path.with_suffix(".prj").write_bytes(b"external metadata")
    with pytest.raises(ValueError, match="sidecars"):
        run(inputs)


def test_changed_during_read(
    inputs: tuple[list[NativeGridSource], IFDContext, Path, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = bom_grid._read_grids  # pyright: ignore[reportPrivateUsage]

    def changed(
        ordered: tuple[NativeGridSource, ...],
        geometry: Path,
        layer: str,
        capture: str,
    ) -> tuple[NativeGridRegistration, tuple[float, float, int], tuple[IFDRow, ...]]:
        data = original(ordered, geometry, layer, capture)
        ordered[0].path.write_bytes(b"changed")
        return data

    monkeypatch.setattr(bom_grid, "_read_grids", changed)
    with pytest.raises(ValueError, match="changed during read"):
        run(inputs)
