"""Read-only EXP-08/13/20 trials against public fixtures and synthetic duration curves.

Run from the checkout with python -m repo-scripts.benchmarks.benchmark_hydraulic_review.
DuckDB is an optional benchmark dependency. No runner settings or shared cache are changed.
"""

import json
from collections import defaultdict
from importlib import import_module
from math import exp
from pathlib import Path
from statistics import mean, median
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import Any

import pandas as pd

from ryan_library.functions.ensemble_statistics import summarise_ensemble
from ryan_library.functions.tuflow.flood_wave import WaveReview, review_po_wave_report
from ryan_library.functions.tuflow.po_timeseries_checks import read_po_measurement

ROOT = Path(__file__).absolute().parents[2] / "tests/test_data"


def historical_runtime() -> dict[str, float]:
    """Use earlier completed starts, holding out all records from the same minute.

    Start stamps only have minute resolution. Require earlier start plus rounded-up
    minute allowance and wall time to precede the target. Same host/build/GPU only.
    """
    from datetime import datetime, timedelta

    history: dict[str, dict[str, Any]] = json.loads((ROOT / "tlf_regression_snapshot.json").read_text(encoding="utf-8"))
    errors: dict[str, list[float]] = defaultdict(list)
    runs = [
        (
            datetime.fromisoformat(row["StartDate"]),
            row["R01"],
            float(row["Final_RunTime"]) * 3600,
            (row["ComputerName"], row["TUFLOW_version"], row["GPU_Device_IDs"]),
        )
        for row in history.values()
        if row["EndStatus"] == "Simulation FINISHED" and row["Final_RunTime"] > 0
    ]
    for start, family, measured, hardware in runs:
        past = [
            (group, sec)
            for stamp, group, sec, machine in runs
            if machine == hardware and stamp + timedelta(seconds=sec + 60) < start
        ]
        same = [sec for group, sec in past if group == family]
        if len(same) >= 2:
            errors["baseline"].append(abs(median(sec for _, sec in past) - measured))
            errors["family"].append(abs(median(same) - measured))
    return {"eligible": len(errors["baseline"]), **{f"{key}_mae_s": mean(vals) for key, vals in errors.items()}}


def duration_trial() -> dict[str, int]:
    """Replay a coarse search against full populations, including a hidden competing peak."""
    hits: dict[str, int] = defaultdict(int)
    for centre in range(20):
        for hidden in (False, True):

            def score(i: int, peak: int = centre, double: bool = hidden) -> float:
                level = 10 + 20 * exp(-(((i - peak) / 3) ** 2))
                if double and i == (peak + 9) % 20:
                    level += 30
                return summarise_ensemble([level + j / 10 for j in range(10)], statistic="median").value

            coarse = {0, 4, 8, 12, 16, 19}
            lead = max(sorted(coarse), key=score)
            sampled = coarse | set(range(max(0, lead - 2), min(20, lead + 3)))
            found = max(sorted(sampled), key=score)
            truth = max(range(20), key=score)
            hits["two_peak" if hidden else "smooth"] += int(found == truth)
            hits["durations_examined"] += len(sampled)
    return dict(hits)


def _read_sources(paths: list[Path]) -> pd.DataFrame:
    frames: list[pd.DataFrame] = []
    for path in paths:
        hours, records = read_po_measurement(path, "Q")
        frames.append(pd.DataFrame(records).assign(run=path.stem, hours=hours))
    return pd.concat(frames, ignore_index=True)


def _wave_pass(paths: list[Path], directory: Path | None) -> tuple[float, list[WaveReview]]:
    start = perf_counter()
    reports = [
        review_po_wave_report(
            path,
            measurement="Q",
            threshold=1,
            reference="L001",
            max_gap_h=0.017,
            rate_limit=10,
            min_reversals=2,
            cache_dir=directory,
        )
        for path in paths
    ]
    return perf_counter() - start, reports


def _wave_trial(paths: list[Path], directory: Path) -> dict[str, float]:
    """Time complete flood-wave reviews, including source checks on every cache hit."""
    uncached, baseline = _wave_pass(paths, None)
    timings: dict[str, list[float]] = {"direct": [uncached], "populated": [], "hit": []}
    for phase in ("populated", "hit", "direct", "hit", "direct", "hit"):
        elapsed, reports = _wave_pass(paths, None if phase == "direct" else directory)
        for original, report in zip(baseline, reports, strict=True):
            status = "direct" if report.cache is None else report.cache["status"]
            if (
                status != phase
                or original.stations != report.stations
                or any(station.error for station in report.stations)
            ):
                msg = f"Unexpected wave review for {phase}, actual cache status {status}"
                raise ValueError(msg)
        timings[phase].append(elapsed)
    return {f"wave_{key}_s": median(values) for key, values in timings.items()}


def cache_trial(root: Path) -> dict[str, float]:
    """Use WP11 generator, selected discharge peaks and an independent shared query."""
    writer = import_module("repo-scripts.benchmarks.benchmark_po_workload").write_po_csv
    paths = [root / f"trial_{i}_PO.csv" for i in range(24)]
    for i, path in enumerate(paths):
        writer(path, run_index=i, locations=12, final_minute=720)
    cache = root / "trial.parquet"
    start = perf_counter()
    raw = _read_sources(paths)
    raw.to_parquet(cache, index=False, compression="zstd")
    results = {
        "build_s": perf_counter() - start,
        "csv_bytes": sum(p.stat().st_size for p in paths),
        "parquet_bytes": cache.stat().st_size,
        "rows": len(raw),
    }
    reference = raw.groupby("run")["L001"].max().sort_index()
    methods = ["csv", "parquet"]
    try:
        duck = import_module("duckdb")
    except ModuleNotFoundError:
        duck = None
    if duck is not None:
        methods.append("duckdb")
    for name in methods:
        times: list[float] = []
        for _ in range(5):
            start = perf_counter()
            if name == "duckdb" and duck is not None:
                peaks = (
                    duck.execute("SELECT run, max(L001) AS peak FROM read_parquet(?) GROUP BY run", [str(cache)])
                    .df()
                    .set_index("run")["peak"]
                    .sort_index()
                )
            else:
                data = _read_sources(paths) if name == "csv" else pd.read_parquet(cache, columns=["run", "L001"])
                peaks = data.groupby("run")["L001"].max().sort_index()
            times.append(perf_counter() - start)
            if peaks.to_dict() != reference.to_dict():
                msg = f"Peak mismatch in {name}"
                raise ValueError(msg)
        results[name + "_median_s"] = median(times)
    results.update(_wave_trial(paths, root / "measurements"))
    return results


if __name__ == "__main__":
    with TemporaryDirectory() as work:
        print(
            json.dumps(
                {"runtime": historical_runtime(), "duration": duration_trial(), "cache": cache_trial(Path(work))},
                indent=2,
            )
        )
