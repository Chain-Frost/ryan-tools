"""Launcher contract tests using synthetic AMS and disposable fake external CLIs."""

from __future__ import annotations

import csv
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from textwrap import dedent

import pytest

SCRIPT = Path(__file__).absolute().parents[2] / "ryan-scripts" / "hydrology-python" / "run_flike_model.py"


@pytest.fixture
def ams(tmp_path: Path) -> Path:
    path = tmp_path / "AMS_123456_Example Gauge.csv"
    path.write_text("Year,AMS\n" + "".join(f"{year},{year - 1999}\n" for year in range(2000, 2008)), encoding="utf-8")
    return path


def run(ams: Path, *args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), "--ams", str(ams), "--output-dir", str(ams.parent / "outputs"), *args],
        cwd=ams.parent,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def test_preview_and_missing_input(ams: Path) -> None:
    result = run(ams)
    assert result.returncode == 0, result.stderr
    assert "Preview only" in result.stdout
    assert not (ams.parent / "outputs").exists()
    assert run(ams.with_name("AMS_123456_Missing.csv")).returncode == 1
    assert run(ams, "--method", "invalid").returncode == 2


@pytest.mark.parametrize(
    "extra", ["2008,0\n", "2008,-1\n", "2008,NaN\n", "2008,1e-999\n", "2000,9\n", "2008,9,extra\n"]
)
def test_invalid_ams(ams: Path, extra: str) -> None:
    with ams.open("a", encoding="utf-8") as stream:
        stream.write(extra)
    assert run(ams, "--run").returncode == 1
    assert not (ams.parent / "outputs").exists()


def test_zero_mixture_opt_in_and_gev_assertions(ams: Path) -> None:
    with ams.open("a", encoding="utf-8") as stream:
        stream.write("2008,0\n")
    assert run(ams, "--allow-research-zero-mixture").returncode == 0
    assert run(ams, "--allow-research-zero-mixture", "--no-allow-research-zero-mixture").returncode == 1
    assert run(ams, "--method", "gev_lmoments", "--year-definition", "calendar year").returncode == 1
    assert (
        run(
            ams, "--method", "gev_lmoments", "--year-definition", "calendar year", "--assert-gev-complete-positive"
        ).returncode
        == 1
    )


def test_lp3_publication_and_existing_output(ams: Path) -> None:
    backend = ams.parent / "fake_lp3.py"
    backend.write_text(
        dedent("""
        import sys
        from pathlib import Path
        args = sys.argv
        output = Path(args[args.index('--output-dir') + 1]) / 'gauge'
        output.mkdir()
        (output / 'quantiles.csv').write_text(
            'return_period_years,expected_parameter_m3s,lower_m3s,upper_m3s\\n'
            '5,12,8,20\\n2,9,3,15\\n', encoding='utf-8')
        """),
        encoding="utf-8",
    )
    original = ams.read_bytes()
    flags = ("--aep", "2", "5", "--lp3-script", str(backend), "--run")
    result = run(ams, *flags)
    assert result.returncode == 0, result.stderr
    destination = ams.parent / "outputs" / "123456_Example_Gauge" / "bayesian_lp3"
    assert (destination / "ams_input.csv").read_bytes() == original
    with (destination / "aep_summary.csv").open(encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert [row["point_estimate_m3s"] for row in rows] == ["9", "12"]
    manifest = json.loads((destination / "run_configuration.json").read_text(encoding="utf-8"))
    assert manifest["input_sha256"] == hashlib.sha256(original).hexdigest()
    assert manifest["lp3_script_sha256"] == hashlib.sha256(backend.read_bytes()).hexdigest()
    before = {path.name: path.read_bytes() for path in destination.iterdir()}
    assert run(ams, *flags).returncode == 1
    assert before == {path.name: path.read_bytes() for path in destination.iterdir()}
    assert ams.read_bytes() == original


@pytest.mark.parametrize("invalid", [False, True])
def test_gev_matches_probability_not_row_order(ams: Path, invalid: bool) -> None:
    module = ams.parent / "ffa_methods.py"
    module.write_text(
        dedent("""
        import json
        import sys
        from pathlib import Path
        args = sys.argv
        settings = json.loads(Path(args[args.index('--settings') + 1]).read_text())
        assert settings['lh_shift'] == 2
        assert settings['non_exceedance_probabilities'] == [0.5, 0.8]
        folder = Path(args[args.index('--output') + 1])
        folder.mkdir()
        (folder / 'results.csv').write_text(
            'input_non_exceedance_probability,meaning,value,unit\\n'
            '0.8,deterministic_fitted_quantile,22,m3/s\\n'
            'PROB,deterministic_fitted_quantile,11,m3/s\\n', encoding='utf-8')
        """).replace("PROB", "0.8" if invalid else "0.5"),
        encoding="utf-8",
    )
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ams.parent)
    result = run(
        ams,
        "--method",
        "gev_lh_fixed",
        "--gev-h",
        "2",
        "--aep",
        "2",
        "5",
        "--assert-gev-complete-positive",
        "--year-definition",
        "calendar year",
        "--run",
        env=env,
    )
    destination = ams.parent / "outputs" / "123456_Example_Gauge" / "gev_lh_fixed_H2"
    if invalid:
        assert result.returncode == 1
        assert not destination.exists()
    else:
        assert result.returncode == 0, result.stderr
        with (destination / "aep_summary.csv").open(encoding="utf-8-sig", newline="") as stream:
            rows = list(csv.DictReader(stream))
        assert [row["point_estimate_m3s"] for row in rows] == ["11", "22"]
        assert all(row["lower_90_m3s"] == row["upper_90_m3s"] == "" for row in rows)


def test_failed_backend_leaves_no_output(ams: Path) -> None:
    backend = ams.parent / "failed.py"
    backend.write_text("raise SystemExit(42)\n", encoding="utf-8")
    result = run(ams, "--lp3-script", str(backend), "--run")
    assert result.returncode == 1
    assert not (ams.parent / "outputs").exists()
