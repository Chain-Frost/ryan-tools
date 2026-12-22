"""Analytical two-wave controls and a real tutorial-format PO file."""

from pathlib import Path

import pytest

from ryan_library.functions.tuflow.flood_wave import analyse_wave, review_po_waves


def test_irregular_waves_and_rate_timestamps() -> None:
    wave = analyse_wave([0, 1, 3, 4, 5], [0, 4, 0, 2, 0], threshold=1, max_gap_h=2, rate_limit=2)
    assert (wave.arrival_h, wave.final_fall_h, wave.duration_h) == (0.25, 4.5, 3.25)
    assert wave.max_rise_per_h == 4
    assert wave.max_recession_per_h == 2
    assert wave.warnings == ("multiple_exceedances", "rapid_change")
    assert [(s.start_h, s.end_h, s.rate_per_h) for s in wave.rate_flags] == [(0, 1, 4)]


def test_censored_signed_series() -> None:
    wave = analyse_wave([0, 1, 2], [-1, -2, -1], threshold=-1.5, max_gap_h=1, rate_limit=1)
    assert wave.arrival_h is None
    assert wave.final_fall_h is None
    assert wave.duration_h == 1
    assert wave.peak_samples == 2
    assert not wave.rate_flags
    assert "censored" in wave.warnings


@pytest.mark.parametrize("times", [[0, 1, 3], [1, 1, 2], [1, 0, 2], [0, 1, float("inf")]])
def test_bad_clock(times: list[float]) -> None:
    with pytest.raises(ValueError):
        analyse_wave(times, [0, 1, 0], threshold=1, max_gap_h=1, rate_limit=1)


def test_po_labels_dry_gap_and_lags(tmp_path: Path) -> None:
    path = tmp_path / "trial_PO.csv"
    path.write_text(
        "Run,Location,H,H,H,H,H\nfile,Time,A,B,C,D,E\n,0,0,0,0,0,0\n,1,0,2,-99999,2,0\n,2,2,0,3,2,0\n,3,0,0,0,0,0\n",
        encoding="utf-8",
    )
    a, b, c, d, e = review_po_waves(path, measurement="H", threshold=1, max_gap_h=1, rate_limit=2, reference="B")
    assert a.peak_lag_h == a.arrival_lag_h == 1
    assert b.peak_lag_h == 0
    assert c.error
    assert c.wave is None
    assert c.arrival_lag_h is None
    assert d.peak_lag_h is None
    assert d.arrival_lag_h == 0
    assert e.wave
    assert e.wave.duration_h == 0
    assert e.arrival_lag_h is None
    with pytest.raises(ValueError, match="Missing reference"):
        review_po_waves(path, measurement="H", threshold=1, max_gap_h=1, rate_limit=2, reference="F")
    path.write_text(path.read_text(encoding="utf-8").replace(",D,E", ",D,d"), encoding="utf-8")
    with pytest.raises(ValueError, match="duplicate"):
        review_po_waves(path, measurement="H", threshold=1, max_gap_h=1, rate_limit=2, reference="A")


def test_module_nine_tutorial() -> None:
    path = Path(__file__).parents[2] / "test_data/tuflow/tutorials/Module_09/results/M09_5m_01p_2hr_001_PO.csv"
    (station,) = review_po_waves(path, measurement="Flow", threshold=1, max_gap_h=0.017, rate_limit=100, reference=None)
    assert station.name == "Loc1_L"
    assert station.wave
    assert station.wave.peak == pytest.approx(93.4108)
    assert station.wave.first_peak_h == pytest.approx(1.116667)
    assert station.wave.final_fall_h is None
