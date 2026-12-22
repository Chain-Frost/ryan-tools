"""Measure larger synthetic local PO reuse with isolated subprocess RSS samples.

Run with ``python -m repo-scripts.benchmarks.benchmark_tuflow_cache_reuse``.
The input and cache are temporary. Result digests enforce parity across modes.
"""

import hashlib
import json
import subprocess
import sys
from dataclasses import asdict
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import cast

import pandas as pd

from ryan_library.functions.tuflow.flood_wave import load_po_wave_measurement, review_loaded_po_wave
from ryan_library.tuflow import CacheMode, load_results

RUNS = 12
STATIONS = 32
FINAL_MINUTE = 1440
_MODULE = "repo-scripts.benchmarks.benchmark_tuflow_cache_reuse"


def _run_case(root: Path, phase: str) -> dict[str, object]:
    workload = import_module("repo-scripts.benchmarks.benchmark_po_workload")
    data = root / "sources"
    cache = root / "cache"
    digest = hashlib.sha256()
    with workload.ProcessMemorySampler() as rss:
        start = perf_counter()
        if phase.startswith("native-"):
            mode = cast("CacheMode", phase.removeprefix("native-").removesuffix("-changed"))
            collection = load_results([data], ["PO"], cache_mode=mode, cache_directory=cache)
            for processor in collection.processors:
                digest.update(pd.util.hash_pandas_object(processor.df, index=True).to_numpy().tobytes())
        else:
            mode = {"wave-fill": "auto", "wave-hit": "readonly", "wave-select-hit": "readonly"}.get(phase, "off")
            for path in sorted(data.glob("*_PO.csv")):
                chosen = phase.startswith("wave-select")
                observations = None
                for threshold in (1.0, 2.0):
                    if observations is None or phase == "wave-reparse":
                        observations = load_po_wave_measurement(
                            path,
                            "Q",
                            cache_dir=cache,
                            cache_mode=cast("CacheMode", mode),
                            locations=["L001", "L005"] if chosen else None,
                            start_h=2.0 if chosen else None,
                            end_h=6.0 if chosen else None,
                        )
                    report = review_loaded_po_wave(
                        observations, threshold=threshold, max_gap_h=0.017, rate_limit=10.0, reference="L001"
                    )
                    digest.update(json.dumps([asdict(station) for station in report.stations]).encode())
        elapsed = perf_counter() - start
    return {
        "seconds": round(elapsed, 3),
        "peak_rss_bytes": rss.sample.peak_parent_rss_bytes,
        "digest": digest.hexdigest(),
    }


def _measure(root: Path, phase: str) -> dict[str, object]:
    result = subprocess.run(
        [sys.executable, "-m", _MODULE, phase, str(root)], check=True, capture_output=True, text=True
    )
    return cast("dict[str, object]", json.loads(result.stdout))


def main() -> None:
    """Generate the source grid, compare cache workflows and report disk growth."""
    workload = import_module("repo-scripts.benchmarks.benchmark_po_workload")
    with TemporaryDirectory() as temporary:
        root = Path(temporary)
        data = root / "sources"
        data.mkdir()
        for index in range(RUNS):
            workload.write_po_csv(data / f"Run_01p_01440m_TP{index + 1:02d}_PO.csv", index, STATIONS, FINAL_MINUTE)
        csv_bytes = sum(source.stat().st_size for source in data.iterdir())
        phases = (
            "wave-reparse",
            "wave-reuse",
            "wave-fill",
            "wave-hit",
            "wave-select",
            "wave-select-hit",
            "native-off",
            "native-auto",
            "native-readonly",
        )
        results = {phase: _measure(root, phase) for phase in phases}
        source = min(data.iterdir())
        cache = root / "cache"
        before = sum(path.stat().st_size for path in cache.rglob("*") if path.is_file())
        source.unlink()
        workload.write_po_csv(source, RUNS + 1, STATIONS, FINAL_MINUTE)
        results["native-auto-changed"] = _measure(root, "native-auto-changed")
        results["native-off-changed"] = _measure(root, "native-off-changed")
        parity = (
            ("wave-reparse", "wave-reuse", "wave-fill", "wave-hit"),
            ("wave-select", "wave-select-hit"),
            ("native-off", "native-auto", "native-readonly"),
            ("native-auto-changed", "native-off-changed"),
        )
        if any(len({results[phase]["digest"] for phase in group}) != 1 for group in parity):
            msg = "TUFLOW cache benchmark parity failed"
            raise ValueError(msg)
        if results["native-off"]["digest"] == results["native-off-changed"]["digest"]:
            msg = "The modified source did not change the native results"
            raise ValueError(msg)
        print(
            json.dumps(
                {
                    "files": RUNS,
                    "stations": STATIONS,
                    "timestamps": FINAL_MINUTE + 1,
                    "csv_bytes": csv_bytes,
                    "wave_cache_bytes": sum(path.stat().st_size for path in cache.glob("*.parquet")),
                    "cache_bytes_after_fill": before,
                    "cache_growth_bytes_after_one_change": sum(
                        path.stat().st_size for path in cache.rglob("*") if path.is_file()
                    )
                    - before,
                    "cases": results,
                },
                indent=2,
            )
        )


if __name__ == "__main__":
    if len(sys.argv) == 3:
        print(json.dumps(_run_case(Path(sys.argv[2]), sys.argv[1])))
    else:
        main()
