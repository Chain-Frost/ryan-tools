"""Review results from simulated RORB time series and TUFLOW POMM peak records."""

from importlib import import_module
from pathlib import Path

import pandas as pd
import pytest

from ryan_library.functions.engineering_review import criteria_table, write_review_workbook
from ryan_library.functions.hydrology.ensemble_review import review_peak_ensemble
from ryan_library.functions.project_criteria import Criterion, Observation, assess_project
from ryan_library.functions.RORB.ensemble_analysis import calculate_peak_flows
from ryan_library.functions.tuflow.pomm_utils import find_aep_dur_median

PLAN = (30, 60)
TPS = range(1, 11)


def _rorb() -> pd.DataFrame:
    values = [
        (d, tp, q)
        for d, flows in ((30, [1, 2, 3, 4, 5, 15, 16, 17, 18, 19]), (60, [11] * 10))
        for tp, q in enumerate(flows, 1)
    ]
    keys = ["Model", "Location", "AEP", "RunID", "Duration", "TP"]
    frame = pd.DataFrame(
        [["=EX", "Outlet", "1%", f"r{d}_{tp}", d, tp, x] for d, tp, q in values for x in (0, q)],
        columns=[*keys, "Flow"],
    )
    return calculate_peak_flows(frame, keys)


def _pomm() -> pd.DataFrame:
    frame = _rorb().rename(
        columns={
            "Model": "trim_runcode",
            "AEP": "aep_text",
            "RunID": "internalName",
            "Duration": "duration_numeric",
            "TP": "tp_numeric",
            "PeakFlow": "AbsMax",
        }
    )
    frame["Type"] = "Flow"
    frame["duration_text"] = frame["duration_numeric"].astype(str) + "m"
    frame["tp_text"] = "TP" + frame["tp_numeric"].astype(str).str.zfill(2)
    return frame.astype({"duration_numeric": "Int32", "tp_numeric": "Int32", "AbsMax": "Float32"})


def test_rankings_distinguish_existing_pomm_summary() -> None:
    pomm = _pomm()
    before = find_aep_dur_median(pomm)
    report = review_peak_ensemble(pomm, model="TUFLOW", durations_min=PLAN, tps=TPS)
    pd.testing.assert_frame_equal(before, find_aep_dur_median(pomm))
    assert set(before["MedianAbsMax"]) == {15, 11}
    ranked = report["Duration review"]
    assert ranked["duration_min"].tolist() == [60, 30]
    assert ranked["critical_by_upper_middle"].tolist() == [False, True]
    assert ranked["critical_by_median"].tolist() == [True, False]
    assert ranked["changed_omissions"].tolist() == [5, 5]
    assert ranked["upper_middle_run"].tolist() == ["r60_6", "r30_6"]
    trials = report["Single omissions"]
    assert trials.loc[trials["winner_set_changed"].astype(bool), "tp"].tolist() == [1, 2, 3, 4, 5]
    rorb = review_peak_ensemble(_rorb(), model="RORB", durations_min=PLAN, tps=TPS)
    for name in rorb:
        pd.testing.assert_frame_equal(rorb[name].iloc[:, 5:], report[name].iloc[:, 5:])


def test_do_not_pool_scenarios_or_infer_plan() -> None:
    a = _pomm()
    b = a.assign(trim_runcode="Proposed", AbsMax=0)
    tables = review_peak_ensemble(pd.concat([a, b]), model="TUFLOW", durations_min=PLAN, tps=TPS)
    assert tables["Duration review"]["leader_gap_pct"].tolist() == [100 / 11, 100 / 11, None, None]
    with pytest.raises(ValueError, match=r"Proposed.*missing"):
        review_peak_ensemble(pd.concat([a, b.iloc[1:]]), model="TUFLOW", durations_min=PLAN, tps=TPS)
    for bad in (
        a.assign(Type="H"),
        a.assign(duration_numeric=1.5),
        a.assign(tp_numeric=pd.Series([pd.NA] * len(a), dtype="Int32")),
        a.assign(AbsMax=True),
        a.assign(Location=None),
        a.assign(internalName="same"),
    ):
        with pytest.raises(ValueError):
            review_peak_ensemble(bad, model="TUFLOW", durations_min=PLAN, tps=TPS)


def test_combined_workbook(tmp_path: Path) -> None:
    rule = Criterion(
        rule_id="A",
        clause="Rev 1 §2",
        asset="A",
        metric="afflux",
        operator="<=",
        limit=0.1,
        unit="m",
        cases=("EX", "P"),
    )
    observed = Observation(asset="A", metric="afflux", case="P", unit="metre", value=0.15, source="=run")
    tables = review_peak_ensemble(_rorb(), model="RORB", durations_min=PLAN, tps=TPS)
    tables["Criteria"] = criteria_table(assess_project([rule], [observed]))
    target = tmp_path / "review.xlsx"
    write_review_workbook(target, tables)
    book = import_module("openpyxl").load_workbook(target)
    try:
        assert book.sheetnames == ["Duration review", "Single omissions", "Criteria", "data-dictionary"]
        assert book["Duration review"]["B2"].data_type == "s"
        assert book["Duration review"]["B2"].value == "=EX"
        assert book["Single omissions"].max_row == 21
        assert book["Criteria"]["K2"].value == "unverified"
        assert book["Criteria"]["M2"].value == "fail"
        assert book["Criteria"]["N3"].value is None
        assert book["Criteria"]["J3"].data_type == "s"
        assert book["Criteria"]["O3"].value == "metre"
    finally:
        book.close()
    original = target.read_bytes()
    with pytest.raises(FileExistsError):
        write_review_workbook(target, tables)
    assert target.read_bytes() == original


def test_discharge_types_do_not_pool_even_with_identical_site_and_run_ids() -> None:
    flow = _pomm()
    kinds = ("Flow", "Structure Flow", "Flow into Region", "Flow out of Region", "Q")
    ensemble = pd.concat([flow.assign(Type=kind) for kind in kinds])
    tables = review_peak_ensemble(ensemble, model="TUFLOW", durations_min=PLAN, tps=TPS)
    counts = tables["Duration review"]["peak_basis"].value_counts().to_dict()
    assert counts == {"Q | absolute Qmax": 2, **{f"{kind} | AbsMax": 2 for kind in kinds[:-1]}}
    assert len(tables["Single omissions"]) == 100
    with pytest.raises(ValueError, match="missing"):
        review_peak_ensemble(ensemble.iloc[1:], model="TUFLOW", durations_min=PLAN, tps=TPS)
