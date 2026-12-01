"""Offline regression on retained BoM grids and authentic ARR responses.

Keep the observed source differences visible; do not infer a provider-certified
rounding tolerance or scalar request datum from this population.
"""

import csv
import hashlib
import json
from collections import Counter
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from typing import TypedDict, cast

import numpy as np
import numpy.typing as npt
import pytest
from shapely.geometry import Polygon

from ryan_library.functions.hydrology.spatial_ifd import (
    GDA94,
    GridSpec,
    IFDEvent,
    IFDSource,
    Point,
    PointCache,
    SpatialIFDGrid,
    collect_grids,
    inspect_cache,
)
from ryan_library.functions.hydrology.spatial_ifd_catchments import CatchmentWeights, catchment_weights
from ryan_library.functions.hydrology.spatial_ifd_rasters import compare_reference, read_reference_raster

FIXTURE = Path(__file__).resolve().parents[2] / "test_data" / "hydrology" / "spatial-ifd-nsw-2026-12-01"
BOM = FIXTURE / "bom2016"
POINT = Point(Decimal("-29.573"), Decimal("152.648"))
NATIVE_GRID = GridSpec(Decimal("-29.4875"), Decimal("152.5875"), 6, 6, crs=GDA94)
# An untransformed-coordinate diagnostic, not confirmation of ARR's scalar datum.
SOURCE = IFDSource(("AllIFDDatasets", "BoM IFD Depths"), "nsw-owner-capture-2026v1", GDA94)
BOM_DURATIONS = (
    1,
    2,
    3,
    4,
    5,
    10,
    15,
    20,
    25,
    30,
    45,
    60,
    90,
    120,
    180,
    270,
    360,
    540,
    720,
    1080,
    1440,
    1800,
    2160,
    2880,
    4320,
    5760,
    7200,
    8640,
    10080,
)
BOM_AEP_CODES = (
    50,
    100,
    200,
    500,
    1000,
    2000,
    5000,
    10000,
    18127,
    20000,
    39347,
    50000,
    63212,
    86466,
    95021,
    98168,
    99752,
    99999,
)
ARR_AEPS = (63.2, 50.0, 39.35, 20.0, 18.13, 10.0, 5.0, 2.0, 1.0, 0.5, 0.2, 0.1, 0.05)
AEP_ALIASES = {Decimal("63.2"): 63212, Decimal("39.35"): 39347, Decimal("18.13"): 18127}
ARR_SHA256 = "ccbcf3a9a9966ce511d753d30ea175fa21e5f23aea17df67becf1213ed5cab68"


class _Member(TypedDict):
    name: str
    size_bytes: int
    sha256: str
    git_blob: str


class _MemberManifest(TypedDict):
    schema_version: int
    files: list[_Member]


class _RawTable(TypedDict):
    index: list[int]
    columns: list[Decimal]
    data: list[list[Decimal]]


class _RawResponse(TypedDict):
    datahub_version: str
    layers: dict[str, dict[str, _RawTable]]


def _bom_path(duration: int, aep_code: int) -> Path:
    return BOM / f"catchment_depth_{duration}min_{aep_code:05d}aep.txt.asc"


def _raw_depths(path: Path) -> list[list[Decimal]]:
    lines = path.read_text(encoding="ascii").splitlines()
    header = dict(line.lower().split() for line in lines[:6])
    assert header == {
        "ncols": "6",
        "nrows": "6",
        "xllcorner": "152.575",
        "yllcorner": "-29.625",
        "cellsize": "0.025",
        "nodata_value": "-9999",
    }, path.name
    values = [[Decimal(token) for token in line.split()] for line in lines[6:]]
    assert len(values) == 6, path.name
    assert all(len(row) == 6 for row in values), path.name
    return values


def _reject_fetch(point: Point) -> bytes:
    pytest.fail(f"Offline fixture regression attempted a live request: {point}")


def test_native_bom_extent_integrity_and_import() -> None:
    """Check every original grid, not just one event or a generated raster."""
    manifest = cast("_MemberManifest", json.loads((FIXTURE / "bom2016-members.json").read_text(encoding="utf-8")))
    assert manifest["schema_version"] == 1
    projection = "IFD2016_projection _epsg4283.prj"
    expected = {_bom_path(duration, code).name for duration in BOM_DURATIONS for code in BOM_AEP_CODES}
    assert len(expected) == 522
    assert len(manifest["files"]) == 523
    assert {entry["name"] for entry in manifest["files"]} == expected | {projection}
    assert {path.name for path in BOM.iterdir()} == expected | {projection}
    assert "Datum         GDA94" in (BOM / projection).read_text(encoding="ascii")
    assert "Spheroid      GRS80" in (BOM / projection).read_text(encoding="ascii")

    for entry in manifest["files"]:
        path = BOM / entry["name"]
        original = path.read_bytes()
        assert len(original) == entry["size_bytes"], path.name
        assert hashlib.sha256(original).hexdigest() == entry["sha256"], path.name
        if path.suffix == ".asc":
            values = np.asarray(_raw_depths(path), dtype=np.float64)
            reference = read_reference_raster(path, assume_crs=GDA94)
            assert reference.spec == NATIVE_GRID, path.name
            assert reference.valid.all(), path.name
            assert np.all(values > 0), path.name
            # GDAL's ASCII reader can use Float32 for decimal tokens. This
            # allowance is only for binary representation, not ARR equivalence.
            np.testing.assert_allclose(
                reference.depths_mm, values, rtol=float(np.finfo(np.float32).eps), atol=0, err_msg=path.name
            )
        assert path.read_bytes() == original, path.name

    centres = tuple(NATIVE_GRID.points())
    assert len(centres) == 36
    assert centres[0] == (0, 0, Point(Decimal("-29.4875"), Decimal("152.5875")))
    assert centres[-1] == (5, 5, Point(Decimal("-29.6125"), Decimal("152.7125")))


def test_genuine_point_cache_and_native_cell_diagnostic(tmp_path: Path) -> None:
    """Replay all 325 events without treating the point as a native-centre capture."""
    raw = (FIXTURE / "results(2).json").read_bytes()
    assert hashlib.sha256(raw).hexdigest() == ARR_SHA256
    independent = cast("_RawResponse", json.loads(raw, parse_float=Decimal))
    assert independent["datahub_version"] == "2026v1"
    original_table = independent["layers"]["AllIFDDatasets"]["BoM IFD Depths"]
    cache_path = tmp_path / "ifd.sqlite3"
    cache = PointCache(cache_path)
    table = cache.store(POINT, SOURCE, raw)
    assert table.durations_min == BOM_DURATIONS[4:]
    assert table.aeps_percent == ARR_AEPS
    assert table.durations_min == tuple(original_table["index"])
    assert table.aeps_percent == tuple(float(aep) for aep in original_table["columns"])
    events = tuple(IFDEvent(duration, aep) for duration in table.durations_min for aep in table.aeps_percent)
    assert len(events) == 325

    # This artificial one-cell extent retains the exact requested coordinates.
    # It is intentionally not the native BoM reference cell.
    point_spec = GridSpec(POINT.latitude, POINT.longitude, 1, 1, crs=GDA94)
    reopened = PointCache(cache_path)
    assert reopened.get(POINT, SOURCE) == raw
    grids = collect_grids(point_spec, SOURCE, reopened, events, fetcher=_reject_fetch)
    assert len(grids) == 325
    coverage = inspect_cache(NATIVE_GRID, SOURCE, reopened, events)
    assert coverage.cached_cells == 0
    assert len(coverage.missing_points) == 36
    assert POINT not in coverage.missing_points
    with pytest.raises(ValueError, match="36 missing points"):
        collect_grids(NATIVE_GRID, SOURCE, reopened, events, fetcher=_reject_fetch)

    # Derive the containing native cell independently from original ASCII edges.
    col = int((POINT.longitude - Decimal("152.575")) / Decimal("0.025"))
    row = int((Decimal("-29.475") - POINT.latitude) / Decimal("0.025"))
    assert (row, col) == (3, 2)
    differences: dict[tuple[int, Decimal], Decimal] = {}
    independent_values = tuple(value for line in original_table["data"] for value in line)
    for event, grid, original_value in zip(events, grids, independent_values, strict=True):
        assert (grid.duration_min, grid.aep_percent) == (event.duration_min, event.aep_percent)
        assert grid.spec == point_spec
        assert (grid.cached_cells, grid.fetched_cells) == (1, 0)
        assert grid.depths_mm.shape == (1, 1)
        candidate = Decimal(str(float(grid.depths_mm[0, 0])))
        assert candidate == original_value
        aep = Decimal(str(event.aep_percent))
        code = AEP_ALIASES.get(aep, int(aep * 1000))
        reference = _raw_depths(_bom_path(event.duration_min, code))[row][col]
        difference = candidate - reference
        if difference:
            differences[event.duration_min, aep] = difference

    # Preserve observed raw-token residuals without asserting an engineering
    # tolerance or fitting a rounding rule to the observed discrepancies.
    assert differences == {
        (5, Decimal("63.2")): Decimal("0.04"),
        (5, Decimal("50.0")): Decimal("0.04"),
        (5, Decimal("39.35")): Decimal("0.05"),
    }
    reference = read_reference_raster(_bom_path(5, 63212), assume_crs=GDA94)
    with pytest.raises(ValueError, match="aligned"):
        compare_reference(grids[0], reference)
    assert reopened.get(POINT, SOURCE) == raw
    assert (FIXTURE / "results(2).json").read_bytes() == raw

NATIVE_CAPTURES = FIXTURE / "arr-native-centres"
NATIVE_SOURCE = IFDSource(SOURCE.table_path, "nsw-native-centres-2026v1", GDA94)


class _CatchmentGeometry(TypedDict):
    rings: list[list[list[float]]]


class _CatchmentFeature(TypedDict):
    attributes: dict[str, int]
    geometry: _CatchmentGeometry


class _CatchmentResponse(TypedDict):
    spatialReference: dict[str, int]
    features: list[_CatchmentFeature]


def _admit_native_captures(cache: PointCache) -> dict[tuple[int, int], _RawTable]:
    """Validate the original bytes before admitting each exact native point."""
    with (NATIVE_CAPTURES / "arr-native-captures.csv").open(encoding="utf-8-sig", newline="") as stream:
        manifest = list(csv.DictReader(stream))
    tables: dict[tuple[int, int], _RawTable] = {}
    for (row, col, point), entry in zip(NATIVE_GRID.points(), manifest, strict=True):
        assert (int(entry["row_zero_based"]), int(entry["column_zero_based"])) == (row, col)
        assert Decimal(entry["native_latitude_gda94"]) == point.latitude
        assert Decimal(entry["native_longitude_gda94"]) == point.longitude
        name = f"r{row:02d}_c{col:02d}.json"
        assert entry["raw_response_filename"] == name
        raw = (NATIVE_CAPTURES / name).read_bytes()
        assert len(raw) == int(entry["bytes"])
        assert hashlib.sha256(raw).hexdigest() == entry["sha256"]
        doc = cast("_RawResponse", json.loads(raw, parse_float=Decimal))
        assert doc["datahub_version"] == entry["version"] == "2026v1"
        independent = doc["layers"]["AllIFDDatasets"]["BoM IFD Depths"]
        table = cache.store(point, NATIVE_SOURCE, raw)
        assert table.durations_min == tuple(independent["index"]) == BOM_DURATIONS[4:]
        assert table.aeps_percent == tuple(float(aep) for aep in independent["columns"]) == ARR_AEPS
        assert cache.get(point, NATIVE_SOURCE) == raw
        tables[row, col] = independent
    assert len(tables) == 36
    return tables


def _authentic_catchment_weights() -> tuple[CatchmentWeights, npt.NDArray[np.float64]]:
    raw = (FIXTURE / "catchment-26775986" / "ahgf-26775986-gda94.json").read_bytes()
    assert hashlib.sha256(raw).hexdigest() == "8c377b295735cdce5c5955b3f5df459d35d9f80a19da876d6fe5ceb726e65907"
    doc = cast("_CatchmentResponse", json.loads(raw))
    assert doc["spatialReference"]["wkid"] == 4283
    assert len(doc["features"]) == 1
    feature = doc["features"][0]
    assert feature["attributes"]["HydroID"] == 26775986
    rings = feature["geometry"]["rings"]
    assert len(rings) == 1
    assert len(rings[0]) == 329
    actual = catchment_weights(NATIVE_GRID, Polygon(rings[0]))
    # Independent Australian Albers area receipt, Windows Python 3.11.16,
    # docs/work/evidence/spatial-ifd/wpf-areas-3.11.16.csv.
    expected = np.zeros((6, 6), dtype=np.float64)
    expected[3, 1] = 319686.163476447
    expected[3, 2] = 1210223.972908626
    expected[4, 0] = 156592.228569851
    expected[4, 1] = 4116438.746461614
    expected[4, 2] = 1364227.062311095
    total = float(np.sum(expected))
    assert actual.catchment_area_m2 == pytest.approx(total, rel=1e-6)
    assert actual.covered_area_m2 == pytest.approx(total, rel=1e-6)
    assert float(np.sum(np.abs(actual.areas_m2 - expected))) / total <= 1e-6
    np.testing.assert_array_equal(actual.areas_m2 > 0, expected > 0)
    return actual, expected


def _check_catchment_event(
    grid: SpatialIFDGrid, weights: CatchmentWeights, independent_areas: npt.NDArray[np.float64]
) -> None:
    mean = float(np.average(grid.depths_mm, weights=independent_areas))
    assert weights.mean_depth(grid) == pytest.approx(mean, rel=1e-6)
    factors = weights.multipliers(grid)
    np.testing.assert_allclose(factors, grid.depths_mm / mean, rtol=1e-6, atol=0)
    assert float(np.average(factors, weights=weights.areas_m2)) == pytest.approx(1.0, rel=0, abs=1e-12)


def _native_event_residuals(
    grid: SpatialIFDGrid, expected: list[list[Decimal]], aep: Decimal
) -> list[Decimal]:
    code = AEP_ALIASES.get(aep, int(aep * 1000))
    path = _bom_path(grid.duration_min, code)
    raw_reference = _raw_depths(path)
    reference = read_reference_raster(path, assume_crs=GDA94)
    assert reference.spec == grid.spec
    assert reference.valid.all()
    original = np.asarray(raw_reference, dtype=np.float64)
    np.testing.assert_array_equal(grid.depths_mm, np.asarray(expected, dtype=np.float64))
    np.testing.assert_allclose(reference.depths_mm, original, rtol=float(np.finfo(np.float32).eps), atol=0)
    residuals = [
        value - depth
        for row, ref_row in zip(expected, raw_reference, strict=True)
        for value, depth in zip(row, ref_row, strict=True)
    ]
    report = compare_reference(grid, reference)
    assert report.compared_cells == 36
    assert report.reference_nodata_cells == 0
    representation_error = float(np.max(np.abs(reference.depths_mm - original))) + 1e-12
    assert report.max_absolute_mm == pytest.approx(float(max(map(abs, residuals))), rel=0, abs=representation_error)
    return residuals


def test_full_native_population_and_authentic_catchment_offline(tmp_path: Path) -> None:
    """Replay every retained cell/event pair and both sources' catchment weighting."""
    cache_path = tmp_path / "native-ifd.sqlite3"
    tables = _admit_native_captures(PointCache(cache_path))
    events = tuple(IFDEvent(duration, aep) for duration in BOM_DURATIONS[4:] for aep in ARR_AEPS)
    cache = PointCache(cache_path)
    coverage = inspect_cache(NATIVE_GRID, NATIVE_SOURCE, cache, events)
    assert coverage.cached_cells == 36
    assert not coverage.missing_points
    grids = collect_grids(NATIVE_GRID, NATIVE_SOURCE, cache, events, fetcher=_reject_fetch)
    assert len(grids) == 325
    weights, independent_areas = _authentic_catchment_weights()
    nonexact: Counter[tuple[int, Decimal]] = Counter()
    residuals: list[Decimal] = []
    for index, (event, grid) in enumerate(zip(events, grids, strict=True)):
        assert (grid.duration_min, grid.aep_percent) == (event.duration_min, event.aep_percent)
        assert grid.spec == NATIVE_GRID
        assert (grid.cached_cells, grid.fetched_cells) == (36, 0)
        duration_index, aep_index = divmod(index, len(ARR_AEPS))
        expected = [[tables[row, col]["data"][duration_index][aep_index] for col in range(6)] for row in range(6)]
        aep = Decimal(str(event.aep_percent))
        differences = _native_event_residuals(grid, expected, aep)
        nonexact[event.duration_min, aep] += sum(value != 0 for value in differences)
        residuals.extend(differences)
        _check_catchment_event(grid, weights, independent_areas)
        code = AEP_ALIASES.get(aep, int(aep * 1000))
        reference = read_reference_raster(_bom_path(event.duration_min, code), assume_crs=GDA94)
        _check_catchment_event(replace(grid, depths_mm=reference.depths_mm), weights, independent_areas)

    # Fixed observations, not a permissive engineering equivalence threshold.
    assert len(residuals) == 11700
    assert sum(value == 0 for value in residuals) == 11608
    assert {event: count for event, count in nonexact.items() if count} == {
        (5, Decimal("63.2")): 34,
        (5, Decimal("50")): 32,
        (5, Decimal("39.35")): 26,
    }
    assert min(residuals) == Decimal("-0.05")
    assert max(residuals) == Decimal("0.05")
