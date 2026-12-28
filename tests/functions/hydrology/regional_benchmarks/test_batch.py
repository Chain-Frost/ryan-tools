"""One selection shared by every catchment, with independent error reporting."""

import csv
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import pytest

from ryan_library.functions.hydrology import kimberley_screening as kimberley
from ryan_library.functions.hydrology import regional_methods as rm
from ryan_library.functions.hydrology import wheatbelt_screening as wheatbelt
from ryan_library.functions.hydrology.regional_flow import methods as pilbara
from ryan_library.functions.hydrology.units import Quantity
from ryan_library.functions.workbook_verification import read_saved_workbook
from ryan_library.orchestrators.hydrology.regional_batch import BatchRow, BatchSite, compare_catchments, pilbara_sites
from tests.functions.hydrology.test_kimberley_screening import example as kimberley_example
from tests.functions.hydrology.test_wheatbelt_screening import example as wheatbelt_example

from .test_inputs import scenario
from .test_suggestions import KEY, OTHER, REGIONS

SOURCE = Path(__file__).parents[3] / "fixtures" / "regional-flow" / "synthetic_catchments.csv"


def test_manual_choice() -> None:
    site = rm.Inputs("F", arr1987=scenario(KEY))
    catalogue = rm.method_catalogue()
    assert len(set(catalogue)) == len(catalogue) == 32
    assert "ARR_RFFE" not in catalogue
    assert rm.available_methods(site, REGIONS, 20, nearby_km=5) == (KEY, OTHER)
    selected = rm.compare_methods(site, REGIONS, 20, nearby_km=5, methods=[OTHER, KEY])
    assert [row.suggestion.method for row in selected] == [OTHER, KEY]
    assert all(row.result for row in selected)
    assert len(rm.compare_methods(site, REGIONS, 20, nearby_km=5, methods=[KEY])) == 1
    for bad in ([], [KEY, KEY], ["typo"], [OTHER], KEY):
        with pytest.raises(ValueError):
            rm.compare_methods(site, REGIONS, 20, nearby_km=0, methods=bad)


def test_hundred_site_csv(tmp_path: Path) -> None:
    with SOURCE.open(encoding="utf-8-sig", newline="") as src:
        row = next(csv.DictReader(src))
    source = tmp_path / "sites.csv"
    with source.open("w", newline="", encoding="utf8") as out:
        writer = csv.DictWriter(out, fieldnames=list(row))
        writer.writeheader()
        for i in range(1, 101):
            writer.writerow({**row, "catchment_id": f"C{i:03}", "mainstream_length_km": "" if i == 50 else "50"})
    cases = pilbara_sites(source)
    assert rm.available_methods(cases[49].inputs, cases[49].regions, 20, nearby_km=0) == (pilbara.METHODS[1],)
    target = tmp_path / "flows.csv"
    with patch.object(pilbara, "calculate", wraps=pilbara.calculate) as calculate:
        results = compare_catchments(cases, pilbara.ARIS, methods=pilbara.METHODS, output=target)
    assert calculate.call_count == 200
    expected: list[BatchRow] = []
    for case in cases:
        for ari in pilbara.ARIS:
            for outcome in rm.compare_methods(case.inputs, case.regions, ari, nearby_km=0, methods=pilbara.METHODS):
                expected.append(
                    BatchRow(case.inputs.catchment_id, ari, outcome.suggestion.method, outcome, outcome.reason)
                )
    assert results == expected
    assert len(results) == 1200
    errors = [r for r in results if r.error]
    assert len(errors) == 6
    assert all(
        r.catchment_id == "C050"
        and r.method == pilbara.METHODS[0]
        and r.flow_m3s is None
        and "mainstream_length_km" in r.error
        for r in errors
    )
    assert sum(r.flow_m3s is not None for r in results) == 1194
    assert results[-1].catchment_id == "C100"
    assert results[-1].flow_m3s
    with target.open(encoding="utf-8-sig", newline="") as stream:
        saved = list(csv.DictReader(stream))
    assert len(saved) == 1200
    assert sum(r["flow_m3s"] == "" and bool(r["reason"]) for r in saved) == 6
    with pytest.raises(FileExistsError):
        compare_catchments(cases[:1], [2], methods=pilbara.METHODS, output=target)


def test_unexpected_failure_is_local() -> None:
    sites = pilbara_sites(SOURCE)[:3]
    original = pilbara.calculate

    def injected(c: pilbara.Catchment, method: pilbara.Method, *, fringe_reference: str = "") -> pilbara.MethodRun:
        if c.identifier == "MIDPOINT" and method == pilbara.METHODS[0]:
            msg = "deliberate failure"
            raise RuntimeError(msg)
        return original(c, method, fringe_reference=fringe_reference)

    with patch.object(pilbara, "calculate", wraps=injected) as calculate:
        rows = compare_catchments(sites, [20, 50], methods=pilbara.METHODS)
    assert calculate.call_count == 6
    assert len(rows) == 12
    assert [row for row in rows if row.error] == [
        BatchRow("MIDPOINT", ari, pilbara.METHODS[0], None, "RuntimeError: deliberate failure") for ari in (20, 50)
    ]
    assert all(row.flow_m3s for row in rows if not row.error)


def test_pilbara_series_reuse_preserves_event_trace_and_geography() -> None:
    site = pilbara_sites(SOURCE)[0]
    nearby = replace(site, regions=(rm.Region("flavell_pilbara", "adjacent map", False, 2),))
    method = pilbara.METHODS[1]
    original = pilbara.frequency_factor

    def factor(method: pilbara.Method, ari: int, area: float) -> tuple[float, dict[str, float]]:
        if ari == 50:
            code = "OUTSIDE_FACTOR_TABLE"
            raise pilbara.InputError(code, "Unavailable Q50 factor")
        return original(method, ari, area)

    with patch.object(pilbara, "frequency_factor", factor):
        with patch.object(pilbara, "calculate", wraps=pilbara.calculate) as calculate:
            fringe_rows = compare_catchments([nearby], [100, 50, 20], methods=[method], nearby_km=2)
            covered_rows = compare_catchments([site], [100, 50, 20], methods=[method])
    assert calculate.call_count == 2
    assert calculate.call_args_list[0].kwargs["fringe_reference"] == "flavell_pilbara, 2 km, adjacent map"
    assert calculate.call_args_list[1].kwargs["fringe_reference"] == ""
    warnings: list[tuple[str, ...]] = []
    for rows in (fringe_rows, covered_rows):
        q100, q50, q20 = rows
        assert [row.ari_years for row in rows] == [100, 50, 20]
        assert q50.outcome is not None
        assert q50.outcome.state == "blocked"
        assert q50.error == "Unavailable Q50 factor"
        assert q100.outcome is not None
        assert q100.outcome.result is not None
        assert q20.outcome is not None
        assert q20.outcome.result is not None
        assert dict(q100.outcome.result.inputs)["q100_factor.factor"] == 2.69
        assert not any(key.startswith(("q50_factor.", "q100_factor.")) for key, _ in q20.outcome.result.inputs)
        assert q100.outcome.result.warnings == q20.outcome.result.warnings
        warnings.append(q100.outcome.result.warnings)
    assert warnings[0] == ("FRINGE_COMPARISON: flavell_pilbara, 2 km, adjacent map", *warnings[1])


def test_kimberley_batch_uses_event_specific_rainfall() -> None:
    review = kimberley_example()
    assert review.rainfall is not None
    site = BatchSite(
        rm.Inputs(review.catchment_id, kimberley=replace(review, rainfall=None)),
        (rm.Region("flavell_kimberley", "map", True),),
        (review.rainfall, replace(review.rainfall, ari_years=2, depth=kimberley.Quantity(120, "mm"))),
    )
    rows = compare_catchments([site], [2, 5, 20], methods=[kimberley.AREA])
    assert [row.ari_years for row in rows] == [2, 5, 20]
    assert rows[1].outcome is not None
    assert rows[1].outcome.state == "blocked"
    for row, depth in ((rows[0], 120), (rows[2], 230)):
        assert row.outcome is not None
        assert row.outcome.result is not None
        assert dict(row.outcome.result.inputs)["declared_rainfall_depth_mm"] == depth


def test_blocked_workbook_retains_aliased_applicability_values(tmp_path: Path) -> None:
    review = wheatbelt_example()
    rain, context, long = review.rainfall
    alternate = replace(
        review,
        geometry={**review.geometry, "area_km2": Quantity(100, "km^2"), "mainstream_length_km": Quantity(15_000, "m")},
        clearing=(Quantity(80, "percent"), *review.clearing[1:]),
        rainfall=(rain, replace(context, depth=Quantity(80, "millimeter")), long),
    )
    case = BatchSite(
        rm.Inputs(review.catchment_id, wheatbelt=alternate), (rm.Region("flavell_wheatbelt", "map", True),)
    )
    target = tmp_path / "comparison.xlsx"
    (result,) = compare_catchments([case], [20], methods=[wheatbelt.METHOD], output=target)
    assert result.flow_m3s is None
    assert "mainstream_length_km" in result.error
    with read_saved_workbook(target) as book:
        checks = {row[3]: row[-2:] for row in book["Applicability Checks"].values}
        inputs = {row[3]: row[4:8] for row in book["Inputs"].values}
    assert checks["area_km2"] == (100, "within")
    assert checks["mainstream_length_km"] == (None, "unavailable")
    assert checks["clearing_min_percent"] == (80, "within")
    assert checks["rain_720min_50ari_mm"] == (80, "within")
    assert inputs["area_km2"] == (100, "km^2", 100, "km²")
    assert inputs["mainstream_length_km"] == (15_000, "m", None, "km")
    assert inputs["rain_720min_50ari_mm"] == (80, "millimeter", 80, "mm")


def test_shared_scope_and_errors() -> None:
    first = BatchSite(rm.Inputs("F", arr1987=scenario(KEY)), REGIONS)
    second = BatchSite(rm.Inputs("G", arr1987=replace(scenario(KEY), catchment_id="G")), REGIONS[:1])
    rows = compare_catchments([first, second], [20], methods=[OTHER, KEY], nearby_km=5)
    assert [r.method for r in rows] == [OTHER, KEY, OTHER, KEY]
    assert rows[2].error
    assert rows[3].flow_m3s
    assert all(r.flow_m3s is None for r in compare_catchments([first], [20]))
    with pytest.raises(ValueError):
        compare_catchments([first, first], [20])
    with pytest.raises(ValueError):
        compare_catchments([first], [20, 20])
    with pytest.raises(ValueError):
        compare_catchments([first], [20], methods=["typo"])
