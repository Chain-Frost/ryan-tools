"""Optional integration: run the actual pinned PR #5 synthetic fixture, not a copied implementation."""

import csv
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from ryan_library.functions.hydrology.regional_flow_comparison.comparison import (
    METHODS,
    REVIEW,
    UNAVAILABLE,
    run_comparison,
)

PR5 = "cf0d2c33d722a2b35d146565d16908239f6b4159"


def rows(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def test_actual_pr5_synthetic_replay(tmp_path: Path) -> None:
    checkout = os.environ.get("REGIONAL_FLOW_PR5_CHECKOUT")
    if checkout is None:
        pytest.skip("set REGIONAL_FLOW_PR5_CHECKOUT to an approved read-only pinned checkout")
    root = Path(checkout).absolute()
    git = shutil.which("git")
    assert git
    head = subprocess.check_output([git, "-C", str(root), "rev-parse", "HEAD"], text=True).strip()
    assert head == PR5
    assert not subprocess.check_output([git, "-C", str(root), "status", "--porcelain", "--untracked-files=no"])
    source = tmp_path / "source"
    subprocess.run(
        [
            sys.executable,
            "-B",
            "-m",
            "improvement_opportunities.regional_flow",
            "--inputs",
            str(root / "tests/fixtures/regional-flow/synthetic_catchments.csv"),
            "--output",
            str(source),
        ],
        env={**os.environ, "PYTHONPATH": str(root / "src"), "PYTHONDONTWRITEBYTECODE": "1"},
        cwd=root,
        check=True,
        capture_output=True,
    )
    before = {p.name: p.read_bytes() for p in source.iterdir()}
    output = tmp_path / "out"
    assert run_comparison(source, output) == {REVIEW: 18, UNAVAILABLE: 24}
    index = {(r["catchment_id"], r["method"], r["source_ari_years"]): r for r in rows(source / "flow_comparison.csv")}
    out = rows(output / "pilbara_rffp_comparison.csv")
    assert len(out) == 42
    for row in out:
        a, b = (index[row["catchment_id"], method, row["source_ari_years"]] for method in METHODS)
        if a["status"] == b["status"] == "CALCULATED_REVIEW":
            assert float(row["combined_flow_m3s"]) == max(float(a["flow_m3s"]), float(b["flow_m3s"]))
        else:
            assert row["combined_flow_m3s"] == ""
    replica = tmp_path / "replay"
    run_comparison(source, replica)
    assert {p.name: p.read_bytes() for p in output.iterdir()} == {p.name: p.read_bytes() for p in replica.iterdir()}
    assert before == {p.name: p.read_bytes() for p in source.iterdir()}
