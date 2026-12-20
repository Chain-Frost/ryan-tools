"""Actual merged Pilbara producer interoperability, using only synthetic reviewed inputs."""

import csv
import os
import subprocess
import sys
from importlib.util import find_spec
from pathlib import Path

import pytest

from ryan_library.functions.hydrology.regional_flow_comparison.comparison import (
    METHODS,
    REVIEW,
    UNAVAILABLE,
    run_comparison,
)


def read_rows(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def test_integrated_pilbara_comparison(tmp_path: Path) -> None:
    if find_spec("ryan_library.functions.hydrology.regional_flow") is None:
        pytest.skip("Merged Pilbara calculator not installed")
    fixture = Path(__file__).parents[3] / "fixtures" / "regional-integration" / "catchments.csv"
    if not fixture.is_file():
        pytest.skip("Parent integration fixture not installed")
    source = tmp_path / "native"
    subprocess.run(
        [
            sys.executable,
            "-m",
            "ryan_library.functions.hydrology.regional_flow",
            "--inputs",
            str(fixture),
            "--output",
            str(source),
        ],
        env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"},
        check=True,
        capture_output=True,
    )
    before = {p.name: p.read_bytes() for p in source.iterdir()}
    output = tmp_path / "diagnostic"
    assert run_comparison(source, output) == {REVIEW: 6, UNAVAILABLE: 6}
    native = {
        (r["catchment_id"], r["method"], r["source_ari_years"]): r for r in read_rows(source / "flow_comparison.csv")
    }
    for row in read_rows(output / "pilbara_rffp_comparison.csv"):
        if row["catchment_id"] == "HELD":
            assert row["combined_flow_m3s"] == row["controlling_method"] == ""
            assert row["flow_2000_m3s"] == row["flow_2006_m3s"] == ""
            assert row["comparison_status"] == UNAVAILABLE
            continue
        a, b = (float(native["NODE", method, row["source_ari_years"]]["flow_m3s"]) for method in METHODS)
        assert float(row["combined_flow_m3s"]) == max(a, b)
        assert row["controlling_method"] == ("BOTH" if a == b else METHODS[0] if a > b else METHODS[1])
        assert row["comparison_status"] == REVIEW
    assert float(native["NODE", METHODS[0], "20"]["flow_m3s"]) == pytest.approx(739.742556553, rel=1e-9)
    assert before == {p.name: p.read_bytes() for p in source.iterdir()}
    replica = tmp_path / "replica"
    run_comparison(source, replica)
    assert {p.name: p.read_bytes() for p in output.iterdir()} == {p.name: p.read_bytes() for p in replica.iterdir()}
