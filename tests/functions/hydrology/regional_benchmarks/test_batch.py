"""One selection shared by every catchment, with independent error reporting."""

import csv
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import pytest

from ryan_library.functions.hydrology import regional_methods as rm
from ryan_library.functions.hydrology.regional_flow import methods as pilbara
from ryan_library.orchestrators.hydrology.regional_batch import BatchSite, compare_catchments, pilbara_sites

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
    results = compare_catchments(cases, [2, 5, 10, 20, 50, 100], methods=pilbara.METHODS, output=target)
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

    with patch.object(pilbara, "calculate", injected):
        rows = compare_catchments(sites, [20], methods=pilbara.METHODS)
    assert len(rows) == 6
    assert rows[2].error == "RuntimeError: deliberate failure"
    assert rows[2].flow_m3s is None
    assert all(row.flow_m3s for row in rows[3:])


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
