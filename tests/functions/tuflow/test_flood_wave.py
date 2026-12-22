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


def test_distinguish_brief_peaks_from_sustained_reversals() -> None:
    # A single spike, a flat gap, then three rapid alternating slopes and a same-sign tail.
    values = [0, 10, 0, 0, 4, 0, 7, 10]
    wave = analyse_wave(range(8), values, threshold=3, max_gap_h=1, rate_limit=2, min_reversals=2)
    (burst,) = wave.oscillations
    assert (burst.start_h, burst.end_h, burst.reversals, burst.largest_abs_rate_per_h) == (3, 6, 2, 7)
    assert "oscillation" in wave.warnings
    assert not analyse_wave(range(8), values, threshold=3, max_gap_h=1, rate_limit=2).oscillations


def test_exact_rate_limit_breaks_an_oscillation() -> None:
    # Irregular time units. Middle step is exactly -2 units per hour.
    wave = analyse_wave([0, 1, 3, 4], [0, 4, 0, 4], threshold=1, max_gap_h=2, rate_limit=2, min_reversals=2)
    assert not wave.oscillations
    with pytest.raises(ValueError, match="at least two consecutive"):
        analyse_wave([0, 1], [0, 1], threshold=0, max_gap_h=1, rate_limit=2, min_reversals=1)


def test_cache_reuses_only_ordinates(tmp_path: Path) -> None:
    from ryan_library.functions.tuflow.flood_wave import review_po_wave_report

    path = tmp_path / "trial_PO.csv"
    path.write_text("Run,Location,H,H\nfile,Time,A,B\n,0,0,0\n,1,4,-99999\n,2,0,2\n,3,4,0\n", encoding="utf-8")
    cache = tmp_path / "private"
    first = review_po_wave_report(
        path, measurement="H", threshold=1, max_gap_h=1, rate_limit=2, reference="A", cache_dir=cache
    )
    second = review_po_wave_report(
        path, measurement="H", threshold=2, max_gap_h=1, rate_limit=2, reference=None, cache_dir=cache, min_reversals=2
    )
    assert first.cache is not None
    assert first.cache["status"] == "populated"
    assert second.cache is not None
    assert second.cache["status"] == "hit"
    assert first.cache["key"] == second.cache["key"]
    assert first.stations[0].wave is not None
    assert first.stations[0].wave.arrival_h == 0.25
    assert second.stations[0].wave is not None
    assert second.stations[0].wave.arrival_h == 0.5
    assert second.stations[0].wave.oscillations
    assert second.stations[1].error
    assert second.stations == review_po_waves(
        path, measurement="H", threshold=2, max_gap_h=1, rate_limit=2, reference=None, min_reversals=2
    )


def test_wrapper_cache_and_explicit_disable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import importlib.util
    import json
    import sys

    script = Path(__file__).parents[3] / "ryan-scripts/TUFLOW-python/po_and_timeseries/review_flood_waves.py"
    spec = importlib.util.spec_from_file_location("review_flood_waves", script)
    assert spec is not None
    assert spec.loader is not None
    wrapper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(wrapper)
    source = tmp_path / "input_PO.csv"
    source.write_text("Run,Location,Flow\nfile,Time,X\n,0,0\n,1,3\n,2,0\n,3,3\n", encoding="utf-8")
    monkeypatch.setattr(wrapper, "CACHE_DIR", tmp_path / "cache")
    monkeypatch.setattr(wrapper, "MIN_REVERSALS", 2)
    arguments = [
        str(script),
        "--po",
        str(source),
        "--threshold",
        "1",
        "--max-gap-h",
        "1",
        "--rate-limit",
        "2",
        "--no-pause",
    ]
    for i, extra in enumerate([["--no-cache", "--no-oscillations"], [], []]):
        output = tmp_path / f"{i}.json"
        monkeypatch.setattr(sys, "argv", [*arguments, "--output", str(output), *extra])
        assert wrapper.main() == 0
        report = json.loads(output.read_text(encoding="utf-8"))
        wave = report["stations"][0]["wave"]
        if i == 0:
            assert report["cache"] is None
            assert not (tmp_path / "cache").exists()
            assert wave["oscillations"] == []
        else:
            assert report["cache"]["status"] == ("populated" if i == 1 else "hit")
            assert wave["oscillations"][0]["reversals"] == 2
    assert wrapper.main() == 1
