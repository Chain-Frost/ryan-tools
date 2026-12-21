"""Synthetic project workflows using the native RORB reader and POMM processor."""

from importlib import import_module
from pathlib import Path

import pandas as pd
import pytest

from ryan_library.functions.project_criteria import Criterion, Observation
from ryan_library.orchestrators.hydrology.ensemble_assessment import AssessmentPlan, assess_rorb, assess_tuflow

SAMPLES = Path(__file__).parents[1] / "fixtures" / "report-reconciliation"
FLOWS = {30: [12, 5, 14, 8], 60: [9, 9, 9, 9]}
PLAN = AssessmentPlan(durations_min=(30, 60), tps=(1, 2, 3, 4))


def _series() -> pd.DataFrame:
    return pd.DataFrame(
        [
            ("Existing", "Outlet", "1%", f"r{d}-{tp}", d, tp, value)
            for d, flows in FLOWS.items()
            for tp, q in enumerate(flows, 1)
            for value in (0, q)
        ],
        columns=["Model", "Location", "AEP", "RunID", "Duration", "TP", "Flow"],
    )


def test_rorb_review_with_criteria_and_report(tmp_path: Path) -> None:
    source = tmp_path / "series.parquet"
    _series().to_parquet(source)
    rule = Criterion(
        rule_id="rule",
        asset="Outlet",
        metric="flow",
        unit="m³/s",
        operator="<=",
        limit=10,
        clause="Example rev 1",
        cases=("r30-1", "unavailable"),
    )
    obs = Observation(asset="Outlet", metric="flow", unit="m³/s", case="r30-1", value=12, source="series.parquet r30-1")
    plan = AssessmentPlan(
        durations_min=PLAN.durations_min,
        tps=PLAN.tps,
        criteria=[rule],
        observations=[obs],
        extracts=(SAMPLES / "model.csv", SAMPLES / "report.csv"),
    )
    output = tmp_path / "results.xlsx"
    result = assess_rorb(source, plan=plan, output=output)
    assert result["Review summary"]["review_count"].tolist() == [2, 0, 1, 1, 3]
    assert result["Criteria"]["rule_status"].tolist() == ["fail", "fail"]
    book = import_module("openpyxl").load_workbook(output)
    try:
        assert book.sheetnames == [*result, "data-dictionary"]
        assert book["Report comparison"]["B6"].value == "run_id, aep_pct, value, unit"
        assert book["Report comparison"]["K6"].value == "peaks.csv row 9"
        assert book["Report comparison"]["T6"].value == "Table 4 B"
    finally:
        book.close()


def test_rorb_incomplete_input_never_publishes(tmp_path: Path) -> None:
    source = tmp_path / "series.parquet"
    output = tmp_path / "results.xlsx"
    data = _series()
    for frame in (data.assign(Method=["A", "B"] * 8), data.iloc[2:], data.assign(Flow=float("nan"))):
        frame.to_parquet(source)
        with pytest.raises(ValueError):
            assess_rorb(source, plan=PLAN, output=output)
        assert not output.exists()


def test_pomm_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    for d, flows in FLOWS.items():
        for tp, q in enumerate(flows, 1):
            run = f"Existing_01.0p_{d:05}m_TP{tp:02}"
            (tmp_path / f"{run}_POMM.csv").write_text(
                f"{run},Location,Flow,Water Level\n,Time,Outlet,Outlet\n"
                f",Maximum (Extracted from Time Series),{q},2\n,Time of Maximum,1,1\n"
                ",Minimum (Extracted From Time Series),0,0\n,Time of Minimum,0,0\n",
                encoding="utf-8",
            )
    result = assess_tuflow([tmp_path], plan=PLAN, output=tmp_path / "results.xlsx")
    assert result["Review summary"]["review_count"].tolist() == [2, 0]
    assert len(result["Single omissions"]) == 8
