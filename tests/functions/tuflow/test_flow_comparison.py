"""Constructed PO controls for revision, reach, path and pattern diagnostics."""

import importlib.util
import json
import sys
from pathlib import Path

import pytest

from ryan_library.functions.tuflow.flood_wave import load_po_wave_measurement
from ryan_library.functions.tuflow.flow_comparison import (
    compare_paths,
    discharge_summary,
    pattern_disagreement,
    reach_changes,
    similar_stations,
)
from ryan_library.orchestrators.tuflow.wave_review import WaveOptions, build_wave_report


def _write(path: Path, rows: str, names: str = "A,B") -> Path:
    path.write_text(f"run,Location,Flow,Flow\nrun,Time,{names}\n" + rows, encoding="utf-8")
    return path


def test_integrates_irregular_signed_hydrograph(tmp_path: Path) -> None:
    data = load_po_wave_measurement(_write(tmp_path / "run_PO.csv", ",0,-2,0\n,0.5,2,0\n,2,-6,0\n"), "Flow")
    values = discharge_summary(data, max_gap_h=1.5, end_limit_m3s=5)
    assert values["A"].net_m3 == pytest.approx(-10800)
    assert values["A"].forward_m3 == pytest.approx(900 + 1350)
    assert values["A"].end_above_limit
    assert not values["B"].end_above_limit
    delta = reach_changes(values, [("A", "B")], peak_limit_m3s=2, volume_limit_m3=10799)[0]
    assert delta.delta_net_m3 == 10800
    assert delta.volume_flag
    assert delta.delta_peak_m3s == -2
    assert not delta.peak_flag
    with pytest.raises(ValueError, match="distinct"):
        reach_changes(values, [("A", "A")], peak_limit_m3s=0, volume_limit_m3=0)
    with pytest.raises(ValueError, match="gap"):
        discharge_summary(data, max_gap_h=1, end_limit_m3s=1)


def test_path_changes_and_ties(tmp_path: Path) -> None:
    def run(rows: str):
        data = load_po_wave_measurement(_write(tmp_path / "run_PO.csv", rows), "Flow")
        return discharge_summary(data, max_gap_h=1, end_limit_m3s=1)

    base = run(",0,1,-1\n,1,1,-1\n")
    revised = run(",0,1,1\n,1,1,1\n")
    change = compare_paths(base, revised, active_above_m3=0)
    assert change.baseline_leaders == ("A",)
    assert change.revised_leaders == ("A", "B")
    assert change.newly_active == ("B",)
    assert compare_paths(base, revised, active_above_m3=3600).revised_leaders == ()
    with pytest.raises(ValueError, match="path sets"):
        compare_paths(base, {"A": revised["A"]}, active_above_m3=0)


def test_similar_requires_signed_sample_agreement(tmp_path: Path) -> None:
    for b, expected in [(2, [("A", "B")]), (-2, []), (0, [])]:
        data = load_po_wave_measurement(_write(tmp_path / "run_PO.csv", f",0,0,0\n,1,2,{b}\n"), "Flow")
        assert similar_stations(data, absolute_tolerance=0, max_gap_h=1) == expected
    bad = load_po_wave_measurement(_write(tmp_path / "run_PO.csv", ",0,0,1\n,1,2,\n"), "Flow")
    with pytest.raises(ValueError, match="Incomplete"):
        similar_stations(bad, absolute_tolerance=1, max_gap_h=1)
    with pytest.raises(ValueError, match="Incomplete"):
        discharge_summary(bad, max_gap_h=1, end_limit_m3s=0)


def test_patterns_require_complete_support() -> None:
    keys = ["p1", "p2", "p3"]
    a = {"p1": 2, "p2": 1, "p3": 2}
    b = {"p2": 3, "p1": 1, "p3": 2}
    result = pattern_disagreement(a, b, expected=keys)
    assert result.first_leaders == ("p1", "p3")
    assert result.second_leaders == ("p2",)
    assert result.reversed_pairs == result.comparable_pairs == 2
    assert result.discordance == 1
    assert pattern_disagreement(dict.fromkeys(keys, 1), b, expected=keys).discordance is None
    with pytest.raises(ValueError, match="complete populations"):
        pattern_disagreement(a, b, expected=[*keys, "p4"])


def test_revision_censoring_and_support(tmp_path: Path) -> None:
    a = _write(tmp_path / "old_PO.csv", ",0,0,0\n,1,4,0\n,2,0,0\n")
    b = _write(tmp_path / "new_PO.csv", ",0,0,0\n,1,4,0\n,2,4,0\n", "A,C")
    result = build_wave_report(WaveOptions(b, "Flow", 2, 1, 4, baseline_po=a))
    assert result.unmatched == 2
    changes = json.loads(json.dumps(result.report))["revision"]["changes"]
    assert changes[0]["peak_shift_h"] is None
    assert changes[0]["final_fall_shift_h"] is None
    assert changes[0]["arrival_shift_h"] == 0
    assert changes[1]["issues"] == ["revised: missing"]
    assert changes[2]["issues"] == ["baseline: missing"]
    _write(b, ",0,0,0\n,1,4,0\n")
    with pytest.raises(ValueError, match="start and end"):
        build_wave_report(WaveOptions(b, "Flow", 2, 1, 4, baseline_po=a))


def test_cli_review(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    script = Path(__file__).parents[3] / "ryan-scripts/TUFLOW-python/po_and_timeseries/review_flood_waves.py"
    spec = importlib.util.spec_from_file_location("review_flood_waves", script)
    assert spec
    assert spec.loader
    wrapper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(wrapper)
    a = _write(tmp_path / "old_PO.csv", ",0,0,0\n,1,4,0\n,2,0,0\n,3,0,0\n")
    b = _write(tmp_path / "new_PO.csv", ",0,0,0\n,1,0,0\n,2,4,4\n,3,0,0\n")
    output = tmp_path / "out.json"
    args = [
        str(script),
        "--baseline-po",
        str(a),
        "--po",
        str(b),
        "--threshold",
        "2",
        "--rate-limit",
        "4",
        "--max-gap-h",
        "1",
        "--output",
        str(output),
        "--reach",
        "A",
        "B",
        "--end-limit-m3s",
        "0",
        "--peak-limit-m3s",
        "0",
        "--volume-limit-m3",
        "0",
        "--similar-within",
        "0",
    ]
    monkeypatch.setattr(sys, "argv", args)
    assert wrapper.main() == 0
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["similar"]["pairs"] == [["A", "B"]]
    assert report["flow"]["stations"]["B"]["net_m3"] == 14400
    assert not report["reaches"]["changes"][0]["volume_flag"]
    first = report["revision"]["changes"][0]
    assert first["peak_shift_h"] == first["arrival_shift_h"] == first["final_fall_shift_h"] == 1
    assert wrapper.main() == 1
