"""Check event ordering independently of discovery and lexical run order."""

from dataclasses import replace
from pathlib import Path

import pandas as pd
import pytest

from ryan_library.functions.engineering_review import write_review_workbook
from ryan_library.functions.file_verification import hash_file
from ryan_library.functions.tuflow.population_review import Attempt, PeakKey, PopulationPlan, Receipt, event_order_table


def _cohort(root: Path) -> tuple[PopulationPlan, pd.DataFrame]:
    attempts: list[Attempt] = []
    receipts: list[Receipt] = []
    keys: list[PeakKey] = []
    rows: list[dict[str, object]] = []
    for run, peak in (("B", 17), ("A", 19), ("Z", 19)):
        log = root / f"{run}.tlf"
        log.write_text("Final Times\nClock Time: [2 h]\nSimulation FINISHED\n", encoding="utf-8")
        path = root / f"{run}.csv"
        path.write_text(str(peak), encoding="utf-8")
        attempts.append(Attempt(run, run, 1, log, 0))
        receipts.append(Receipt(run, path, hash_file(path).hex()))
        keys.append(PeakKey(run, "Bridge", "Flow"))
        rows.append({"internalName": run, "Location": "Bridge", "Type": "Flow", "path": path, "AbsMax": peak})
    return PopulationPlan("Design", tuple(keys), tuple(attempts), tuple(receipts)), pd.DataFrame(rows)


def _review(plan: PopulationPlan, peaks: pd.DataFrame, percent: dict[str, float]) -> pd.DataFrame:
    return event_order_table(plan, peaks, aep_percent=percent, scenario="Existing", duration_min=60, unit="m3/s")


def test_adjacent_order_and_holds(tmp_path: Path) -> None:
    plan, peaks = _cohort(tmp_path)
    percent: dict[str, float] = {"A": 5, "B": 1, "Z": 20}
    result = _review(plan, peaks, percent)
    assert result["frequent_run"].tolist() == ["Z", "A"]
    assert result["event_order"].tolist() == ["Tie", "Reversal"]
    assert result["peak_change"].tolist() == [0, -2]
    write_review_workbook(tmp_path / "review.xlsx", {"Event order": result})
    assert _review(plan, peaks, {"A": 1, "B": 20, "Z": 5})["event_order"].tolist() == ["Increase", "Tie"]
    for invalid in (peaks.iloc[1:], pd.concat([peaks, peaks])):
        with pytest.raises(ValueError, match="Population hold"):
            _review(plan, invalid, percent)
    mixed = replace(plan, required=(*plan.required[:-1], PeakKey("Z", "Other", "Flow")))
    with pytest.raises(ValueError, match="location"):
        _review(mixed, peaks, percent)
    plan.receipts[0].path.write_text("changed", encoding="utf-8")
    with pytest.raises(ValueError, match="Unverified result bytes"):
        _review(plan, peaks, percent)


@pytest.mark.parametrize("probability", [0, -1, 101, 5, True, float("nan"), "1 EY"])
def test_bad_schedule(tmp_path: Path, probability: float) -> None:
    plan, peaks = _cohort(tmp_path)
    with pytest.raises(ValueError, match="AEP"):
        _review(plan, peaks, {"A": 5, "B": probability, "Z": 20})
