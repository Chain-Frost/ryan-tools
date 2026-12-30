"""Independent frequency checks, manual drift detection and chart isolation."""

import csv
import doctest
from dataclasses import replace
from pathlib import Path

import pytest

from ryan_library.functions.hydrology import event_frequency as freq
from ryan_library.functions.hydrology import regional_methods as rm
from ryan_library.functions.hydrology.arr1987.screening import Quantity
from ryan_library.functions.hydrology.regional_flow import methods as p
from ryan_library.functions.hydrology.regional_flow_reporting.excel import dependencies
from ryan_library.orchestrators.hydrology.regional_batch import (
    AnnualPoint,
    BatchSite,
    compare_catchments,
    pilbara_sites,
)
from ryan_library.orchestrators.hydrology.regional_flow_workflow import CatchmentColumn
from ryan_library.orchestrators.hydrology.regional_manual import MANUAL, render

from .examples import KEY, REGIONS, scenario
from .test_batch import SOURCE


def test_manual_currency() -> None:
    assert (Path(__file__).resolve().parents[4] / MANUAL).read_text(encoding="utf8") == render(), (
        "Reinstall and run python -m ryan_library.orchestrators.hydrology.regional_manual"
    )
    assert doctest.testmod(freq).failed == 0
    for key in rm.method_catalogue():
        m = rm.method_info(key)
        assert m.identifier == key
        assert m.source
        assert m.requirements == rm.method_requirements(key)
        assert m.bounds == rm.method_bounds(key)
        assert m.bounds or key == "ARR1987_EASTERN_GOLDFIELDS_PRM"
        assert all(b.unit and b.minimum <= b.maximum for b in m.bounds)
    with pytest.raises(ValueError):
        rm.method_bounds("ARR1987_GASCOYNE_PRM")


def test_limits() -> None:
    area = [b for b in rm.method_bounds(KEY) if b.field == "area_km2"]
    assert len(area) == 2
    assert area[0].accepts(12000)
    assert not area[1].accepts(12000)
    assert area[0].accepts(40.5)
    assert area[1].accepts(10000)
    karri = rm.method_bounds("ARR1987_SW_KARRI_CLEARED_PRM")[-1]
    assert not karri.accepts(15)
    assert karri.accepts(15.01)
    jarrah = rm.method_bounds("ARR1987_SW_JARRAH_LATERITE_PRM")[-1]
    assert jarrah.events == (2, 5, 20, 50)
    assert not jarrah.accepts(49)
    assert not any(b.field == "eas_m_per_km" for b in rm.method_bounds("GF-L12-N"))


@pytest.mark.parametrize(
    ("years", "annual", "partial"),
    [(2, 50, 39.34693402873666), (5, 20, 18.12692469220182), (100, 1, 0.995016625083195)],
)
def test_probability(years: int, annual: float, partial: float) -> None:
    assert freq.aep_from_ari(years, basis="annual") == annual
    assert freq.ari_from_aep(annual, basis="annual") == years
    assert freq.aep_from_ari(years, basis="partial") == pytest.approx(partial)
    assert p.partial_series_aep_percent(years) == pytest.approx(partial)
    assert freq.ari_from_aep(partial, basis="partial") == pytest.approx(years)
    assert freq.ey_from_aep(partial) == pytest.approx(1 / years)
    assert freq.aep_1_in_x_from_ari(years, basis="partial") == pytest.approx(100 / partial)


@pytest.mark.parametrize("value", [0, -1, float("nan"), float("inf"), True])
def test_bad_frequency(value: float) -> None:
    with pytest.raises(ValueError):
        freq.aep_from_ari(value, basis="partial")
    with pytest.raises(ValueError):
        freq.ari_from_aep(value, basis="annual")


def test_convention_endpoints() -> None:
    assert freq.aep_from_ari(0.5, basis="partial") == pytest.approx(86.4664716763)
    assert freq.ari_from_aep(100, basis="annual") == 1
    with pytest.raises(ValueError):
        freq.aep_from_ari(0.5, basis="annual")
    with pytest.raises(ValueError):
        freq.ari_from_aep(100, basis="partial")


def test_mixed_chart(tmp_path: Path) -> None:
    path = tmp_path / "chart.xlsx"
    sites = pilbara_sites(SOURCE)[:2]
    points = [AnnualPoint("NODE", "RFFE", 50, 123, "=synthetic")]
    rows = compare_catchments(sites, [2, 5], methods=p.METHODS, external=points, output=path)
    assert len(rows) == 8
    assert all(r.flow_m3s for r in rows)
    book = dependencies().load_workbook(path)
    assert book["Method Catalogue"].max_row == 33
    assert book["Data Dictionary"].max_row > 50
    assert book["Calculation Trace"].max_row > 10
    assert book["References"]["D" + str(book["References"].max_row)].data_type == "s"
    charts = book["Charts"]._charts
    assert [len(c.series) for c in charts] == [2, 3]
    assert charts[0].x_axis.scaling.logBase == 10
    assert charts[0].series[0].xVal.numRef.f == "'Plot Data'!$C$2:$C$3"
    assert charts[1].series[0].yVal.numRef.f == "'Plot Data'!$D$6:$D$7"
    data = list(book["Plot Data"].values)
    assert data[1][2] == pytest.approx(18.1269246922)
    assert data[2][2] == pytest.approx(39.3469340287)
    assert data[-1] == ("NODE", "RFFE", 50, 123)
    before = path.read_bytes()
    with pytest.raises(FileExistsError):
        compare_catchments(sites, [2], output=path)
    assert path.read_bytes() == before


def test_unknown_and_blocked(tmp_path: Path) -> None:
    review = scenario(KEY)
    blocked = replace(review, catchment_id="B", quantities={**review.quantities, "area_km2": Quantity(12000, "km²")})
    cases = [BatchSite(rm.Inputs(r.catchment_id, arr1987=r), REGIONS) for r in (blocked, review)]
    path = tmp_path / "review.xlsx"
    rows = compare_catchments(cases, [2], methods=[KEY], output=path)
    assert rows[0].error
    assert rows[1].flow_m3s is not None
    book = dependencies().load_workbook(path)
    assert book["Results"]["D3"].value is None
    assert not book["Charts"]._charts
    assert book["Results"]["F2"].value is None
    assert any(r[0] == "B" and r[-2:] == (12000, "outside") for r in book["Applicability Checks"].values)
    outcome = rows[1].outcome
    assert outcome is not None
    assert outcome.result is not None
    references = list(book["References"].values)
    assert references.count(("F", KEY, 2, outcome.result.source_locator)) == 1
    assert all(ref[:3] != ("B", KEY, 2) for ref in references)
    labelled = tmp_path / "annual.xlsx"
    compare_catchments(cases, [2], methods=[KEY], output=labelled, basis={KEY: "annual"})
    plotted = dependencies().load_workbook(labelled)
    assert plotted["Plot Data"].max_row == 2
    assert plotted["Plot Data"]["C2"].value == 50
    assert plotted["Plot Data"]["A2"].value == "F"
    # A chart convention changes the abscissa only. Compare at the same XLSX precision.
    assert plotted["Plot Data"]["D2"].value == book["Results"]["F3"].value
    assert plotted["Results"]["F3"].value == book["Results"]["F3"].value


def test_workbook_declared_and_effective_units(tmp_path: Path) -> None:
    review = scenario(KEY)
    converted = replace(
        review,
        geometry_source="=survey records",
        quantities={**review.quantities, "area_km2": Quantity(10_000, "ha").to("km²")},
    )
    mismatch = replace(review, catchment_id="B", quantities={**review.quantities, "area_km2": Quantity(10_000, "ha")})
    cases = [BatchSite(rm.Inputs(r.catchment_id, arr1987=r), REGIONS) for r in (converted, mismatch)]
    path = tmp_path / "input_units.xlsx"
    rows = compare_catchments(cases, [20], methods=[KEY], output=path)
    # MRWA Streamflow Based Methods Tables 2.1 and 2.2, Pilbara loam at 100 km².
    # Independently evaluated powers, then Q5 times 3.20. Allow rounding of the
    # 12-place targets and XLSX round trips only (m³/s), not model uncertainty.
    index = pytest.approx(101.968999673762, abs=1e-9, rel=0)
    peak = pytest.approx(326.300798956039, abs=1e-9, rel=0)
    assert rows[0].flow_m3s == peak
    assert rows[1].flow_m3s is None
    outcome = rows[0].outcome
    assert outcome is not None
    assert outcome.result is not None
    assert outcome.result.flow_unit == "m³/s"
    book = dependencies().load_workbook(path)
    try:
        inputs = list(book["Inputs"].values)
        assert ("F", KEY, 20, "area_km2", 10_000, "ha", 100, "km²", "=survey records", None) in inputs
        assert ("B", KEY, 20, "area_km2", 10_000, "ha", None, "km²", "fixture", None) in inputs
        assert book["Inputs"]["I2"].data_type == "s"
        trace = list(book["Calculation Trace"].values)
        assert ("F", KEY, 20, "area_km2", 100, "km²") in trace
        assert ("F", KEY, 20, "mar_mm", 300, "mm/year") in trace
        assert ("F", KEY, 20, "index_flow_m3s", index, "m³/s") in trace
        assert book["Results"]["F2"].value == peak
        assert book["Results"]["D2"].value is None
        assert ("F", KEY, 20, "factor.lower", 100, "km²") in trace
        assert ("F", KEY, 20, "factor.value", 3.2, "dimensionless") in trace
        assert all(record[0] != "B" for record in trace)
        assert [row[-1] for row in book["Results"].values] == ["flow_unit", "m³/s", "m³/s"]
    finally:
        book.close()


def test_workbook_preserves_csv_unit_declaration(tmp_path: Path) -> None:
    with SOURCE.open(encoding="utf-8-sig", newline="") as file:
        row = next(csv.DictReader(file))
    row["Area in hectares"] = str(float(row.pop("area_km2")) * 100)
    source = tmp_path / "hectares.csv"
    with source.open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(row))
        writer.writeheader()
        writer.writerow(row)
    sites = pilbara_sites(source, columns={"area_km2": CatchmentColumn("Area in hectares", "ha", "Synthetic survey")})
    path = tmp_path / "hectares.xlsx"
    method = p.METHODS[0]
    rows = compare_catchments(sites, [2], methods=[method], output=path)
    assert rows[0].flow_m3s is not None
    book = dependencies().load_workbook(path)
    try:
        assert (
            row["catchment_id"],
            method,
            2,
            "area_km2",
            row["Area in hectares"],
            "ha",
            float(row["Area in hectares"]) / 100,
            "km²",
            "Synthetic survey",
            "Area in hectares",
        ) in list(book["Inputs"].values)
    finally:
        book.close()


def test_external_validation(tmp_path: Path) -> None:
    sites = pilbara_sites(SOURCE)[:1]
    path = tmp_path / "invalid.xlsx"
    good = AnnualPoint("NODE", "RFFE", 50, 123, "source")
    for points in (
        [good, good],
        [replace(good, catchment_id="typo")],
        [replace(good, aep_percent=101)],
        [replace(good, flow_m3s=float("nan"))],
        [replace(good, method=KEY)],
    ):
        with pytest.raises(ValueError):
            compare_catchments(sites, [2], external=points, output=path)
        assert not path.exists()
