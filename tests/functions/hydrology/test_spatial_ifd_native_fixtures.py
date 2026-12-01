"""Offline regression against the retained native BoM grids and one genuine ARR point.

The supplied point is not at a native cell centre. These checks preserve the
observed diagnostic and do not establish spatial-grid or request-datum parity.
"""

import hashlib
import json
from decimal import Decimal
from pathlib import Path
from typing import TypedDict, cast

import numpy as np
import pytest

from ryan_library.functions.hydrology.spatial_ifd import (
    GDA94,
    GridSpec,
    IFDEvent,
    IFDSource,
    Point,
    PointCache,
    collect_grids,
    inspect_cache,
)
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
