"""Independent planned-run, GIS and map controls. No solver or QGIS runtime required."""

from dataclasses import replace
from importlib import import_module
from pathlib import Path
from zipfile import ZipFile

import numpy as np
import pandas as pd
import pytest

from ryan_library.functions.delivery_spatial import (
    AffluxControl,
    LayerRequirement,
    afflux_table,
    extent_table,
    gis_delivery_table,
)
from ryan_library.functions.engineering_review import write_review_workbook
from ryan_library.functions.file_verification import hash_file
from ryan_library.functions.tuflow.performance_review import performance_tables
from ryan_library.functions.tuflow.population_review import (
    Attempt,
    PeakKey,
    PopulationPlan,
    Receipt,
    population_table,
    require_population,
)
from ryan_library.orchestrators.tuflow import pomm_max_items as pomm


def _run(root: Path, name: str, ref: str, hours: float = 2.0) -> Attempt:
    log = root / ref / (name + ".tlf")
    log.parent.mkdir()
    log.write_text(f"Final Times\nClock Time: [{hours} h]\nSimulation FINISHED\n", encoding="utf-8")
    return Attempt(name, ref, 1, log, 0)


def _case(root: Path) -> tuple[PopulationPlan, pd.DataFrame]:
    run = _run(root, "Q", "A")
    result = root / "Q_POMM.csv"
    result.write_bytes(b"initial result")
    receipt = Receipt("A", result, hash_file(result).hex())
    plan = PopulationPlan("P1", (PeakKey("Q", "Outlet", "Flow"),), (run,), (receipt,))
    return plan, pd.DataFrame(
        [{"internalName": "Q", "Location": "Outlet", "Type": "Flow", "path": result, "AbsMax": 0.0}]
    )


def test_population_checks_identity_coverage_and_bytes(tmp_path: Path) -> None:
    plan, raw = _case(tmp_path)
    require_population(plan, raw)
    for frame in [pd.DataFrame(), pd.concat([raw, raw]), raw.assign(AbsMax=np.nan), raw.assign(Type="Level")]:
        with pytest.raises(ValueError, match="Population hold"):
            require_population(plan, frame)
    more = replace(plan, required=(*plan.required, PeakKey("Other", "Outlet", "Flow")))
    assert population_table(more, raw)["review_status"].tolist() == ["Hold", "Matched"]
    with pytest.raises(ValueError, match="Ambiguous"):
        require_population(replace(plan, attempts=plan.attempts * 2), raw)
    plan.receipts[0].path.write_bytes(b"changed result")
    with pytest.raises(ValueError, match="bytes"):
        require_population(plan, raw)


@pytest.mark.parametrize("code", [1, 0, None])
def test_never_fall_back_to_old_result(tmp_path: Path, code: int | None) -> None:
    plan, raw = _case(tmp_path)
    retry = replace(_run(tmp_path, "Q", "B"), sequence=2, exit_code=code)
    failed = replace(plan, attempts=(retry, *plan.attempts))
    review = population_table(failed, raw)
    assert review.loc[0, "attempt_ref"] == "B"
    assert review.loc[0, "producer"] == "A"
    assert "stale" in str(review.loc[0, "reason"])
    retry.log.write_text("Aborted", encoding="utf-8")
    with pytest.raises(ValueError, match="hold"):
        require_population(replace(failed, receipts=(replace(plan.receipts[0], attempt="B"),)), raw)


def test_hold_before_export(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    plan, raw = _case(tmp_path)

    def aggregate(**_kwargs: object) -> pd.DataFrame:
        return raw

    monkeypatch.setattr(pomm, "aggregated_from_paths", aggregate)
    with pytest.raises(ValueError, match="Population hold"):
        pomm.export_mean_peak_report(
            script_directory=tmp_path, population=replace(plan, receipts=()), use_live_dashboard=False
        )
    assert not list(tmp_path.glob("*.xlsx"))


@pytest.mark.parametrize("footer", ["", "Final Cumulative ME: 0.21 %\n"])
def test_performance_and_decision_history(tmp_path: Path, footer: str) -> None:
    runs = (_run(tmp_path, "Base", "A"), _run(tmp_path, "Check", "B", 2.5))
    with runs[1].log.open("a", encoding="utf-8") as stream:
        stream.write(footer)
    plan = PopulationPlan("P1", tuple(PeakKey(x, "L", "Flow") for x in ("Base", "Check", "Missing")), runs, ())
    attempts = tmp_path / "attempts.csv"
    attempts.write_text(
        "project,plan_ref,run_id,attempt_ref,log_ref,source_status,master_snapshot,master_row,append_outcome,clock_h,solver_build,host,execution_profile,workload_ref,baseline_attempt,decision\n"
        "Demo,P1,Base,A,A/Base.tlf,Complete,M,2,Added,2,v1,H,GPU,W,,Reference\n"
        "Demo,P1,Check,B,B/Check.tlf,Complete,M,3,Added,2.5,v1,H,GPU,W,A,Compared\n",
        encoding="utf-8",
    )
    exceptions = tmp_path / "exceptions.csv"
    exceptions.write_text(
        "project,plan_ref,run_id,attempt_ref,exception_id,revision,state,evidence_ref,decision_ref,reviewer,review_date\n"
        "Demo,P1,Check,B,E,1,Open,log,,,\nDemo,P1,Check,B,E,2,Closed,log,review,R,2026-12-20\n",
        encoding="utf-8",
    )
    master = tmp_path / "log.xlsx"
    book = import_module("openpyxl").Workbook()
    sheet = book.active
    sheet.title = "Log Summary"
    sheet.append(["Runcode", "orig_log_path", "Final_RunTime"])
    for a, t in zip(runs, (2, 2.5), strict=True):
        sheet.append([a.run, str(a.log), t])
    book.save(master)
    tables = performance_tables(plan, project="Demo", attempts=attempts, exceptions=exceptions, master=("M", master))
    assert tables["Attempts"]["review_status"].tolist() == ["Matched", "Matched", "Hold"]
    assert tables["Attempts"].loc[1, "change_pct"] == 25
    assert tables["Exceptions"]["review_status"].tolist() == ["Superseded", "Decided"]
    write_review_workbook(tmp_path / "review.xlsx", tables)
    attempts.write_text(attempts.read_text(encoding="utf-8").replace("GPU,W,A", "CPU,W,A"), encoding="utf-8")
    assert (
        performance_tables(plan, project="Demo", attempts=attempts, exceptions=exceptions)["Attempts"].loc[
            1, "change_pct"
        ]
        is None
    )
    with exceptions.open("a", encoding="utf-8") as stream:
        stream.write("Demo,P1,Check,B,E,2,Open,log,,,\n")
    with pytest.raises(ValueError, match="revision"):
        performance_tables(plan, project="Demo", attempts=attempts, exceptions=exceptions)


def _grid(
    path: Path,
    values: list[float],
    *,
    mask: tuple[int, int] | None = None,
    nodata: float = -9999,
    unit: str | None = None,
    scale: float = 1,
    offset: float = 0,
) -> None:
    rio = import_module("rasterio")
    with rio.open(
        path,
        "w",
        driver="GTiff",
        width=2,
        height=1,
        count=1,
        crs="EPSG:7850",
        transform=rio.transform.from_origin(500000, 7000010, 10, 10),
        dtype="float32",
        nodata=nodata,
    ) as ds:
        ds.write(np.array([values], dtype="float32"), 1)
        if unit is not None:
            ds.set_band_unit(1, unit)
        ds.scales = (scale,)
        ds.offsets = (offset,)
        if mask is not None:
            ds.write_mask(np.array([mask], dtype="uint8"))


def _polygon(path: Path) -> None:
    fiona = import_module("fiona")
    with fiona.open(
        path,
        "w",
        driver="GPKG",
        crs="EPSG:7850",
        layer="A",
        schema={"geometry": "Polygon", "properties": {"value": "int"}},
    ) as ds:
        ds.write(
            {
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [
                        [(500010, 7000000), (500020, 7000000), (500020, 7000010), (500010, 7000010), (500010, 7000000)]
                    ],
                },
                "properties": {"value": 1},
            }
        )


@pytest.mark.parametrize("suffix", [".qgs", ".qgz"])
def test_missing_sublayer_and_wrong_crs(tmp_path: Path, suffix: str) -> None:
    package = tmp_path / "sites.gpkg"
    _polygon(package)
    xml = (
        "<qgis><projectlayers>"
        + "".join(
            f"<maplayer><id>{name}</id><provider>ogr</provider><datasource>./sites.gpkg|layername={name}</datasource></maplayer>"
            for name in "AB"
        )
        + "</projectlayers></qgis>"
    )
    project = tmp_path / ("test" + suffix)
    if suffix == ".qgs":
        project.write_text(xml, encoding="utf-8")
    else:
        with ZipFile(project, "w") as archive:
            archive.writestr("test.qgs", xml)
    layers = [LayerRequirement(name, package, 7850, name) for name in "AB"]
    assert gis_delivery_table(project, layers)["review_status"].tolist() == ["Matched", "Hold"]
    assert gis_delivery_table(project, [replace(layers[0], epsg=4326)])["review_status"].tolist() == ["Hold", "Hold"]


def test_signed_levels_transition_codes_and_polygon_centres(tmp_path: Path) -> None:
    diff, wd, depth, mask, vector = [
        tmp_path / name for name in ("diff.tif", "wd.tif", "depth.tif", "mask.tif", "extent.gpkg")
    ]
    _grid(diff, [-0.25, -9999])
    _grid(wd, [-9999, 99], unit="code")
    controls = [AffluxControl(0, 0, -0.25), AffluxControl(0, 1, None, 99)]
    signed = afflux_table(diff, wd, controls, tolerance_m=0)
    assert signed["review_status"].tolist() == ["Matched", "Matched"]
    assert afflux_table(diff, wd, [AffluxControl(0, 0, 0.25)], tolerance_m=0).loc[0, "review_status"] == "Hold"
    _grid(depth, [4, 0.125], mask=(0, 255))
    _grid(mask, [0, 1], nodata=0)
    _polygon(vector)
    area = extent_table(depth, mask, vector, cutoff_m=0.125, expected_area_m2=100, tolerance_m2=0)
    assert area.loc[0, "review_status"] == "Matched"
    write_review_workbook(tmp_path / "map.xlsx", {"Afflux": signed, "Extent": area})
    _grid(mask, [1, 0], nodata=0)
    changed = extent_table(depth, mask, vector, cutoff_m=0.125, expected_area_m2=100, tolerance_m2=0)
    assert changed.loc[0, "review_status"] == "Hold"
    assert changed.loc[0, "invalid_cells"] == 1
    assert changed.loc[0, "polygon_mismatches"] == 2


@pytest.mark.parametrize(
    ("unit", "scale", "offset", "message"),
    [("m", 0.01, 0, "scale 0.01"), (None, 1, -1, "offset -1"), ("ft", 1, 0, "unit .*received 'ft'")],
)
def test_delivery_rejects_incompatible_physical_band_metadata(
    tmp_path: Path, unit: str | None, scale: float, offset: float, message: str
) -> None:
    grid, codes, mask, vector = [tmp_path / name for name in ("metadata.tif", "wd.tif", "mask.tif", "extent.gpkg")]
    _grid(grid, [100, 0], unit=unit, scale=scale, offset=offset)
    _grid(codes, [-9999, -9999], unit="code")
    _grid(mask, [0, 1], nodata=0)
    _polygon(vector)

    with pytest.raises(ValueError, match=rf"metadata\.tif: band 1.*{message}"):
        afflux_table(grid, codes, [AffluxControl(0, 0, 100)], tolerance_m=0)
    with pytest.raises(ValueError, match=rf"metadata\.tif: band 1.*{message}"):
        extent_table(grid, mask, vector, cutoff_m=1, expected_area_m2=100, tolerance_m2=0)


@pytest.mark.parametrize(("value", "mask", "nodata"), [(5, (0, 255), -9999), (float("nan"), (255, 255), float("nan"))])
def test_afflux_control_distinguishes_missing_sample_from_zero(
    tmp_path: Path, value: float, mask: tuple[int, int], nodata: float
) -> None:
    diff, codes = tmp_path / "levels.tif", tmp_path / "wd.tif"
    _grid(diff, [value, 0], mask=mask, nodata=nodata, unit="m")
    _grid(codes, [-99, -9999], unit="code")

    controls = [AffluxControl(0, 0, None, -99), AffluxControl(0, 1, 0)]
    report = afflux_table(diff, codes, controls, tolerance_m=0)
    assert report["rise_m"].tolist() == [None, 0]
    assert report["review_status"].tolist() == ["Matched", "Matched"]
