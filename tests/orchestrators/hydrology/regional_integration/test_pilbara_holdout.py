"""Exercise the independent fixture through the sealed project interface."""

import json
from pathlib import Path

import pytest

from ryan_library.orchestrators.hydrology.pilbara_holdout import compare
from ryan_library.orchestrators.hydrology.regional_hydrology_workflow import digest, run_project


def test_independent_grid(tmp_path: Path) -> None:
    fixtures = Path(__file__).parents[3] / "fixtures" / "regional-flow"
    reference = fixtures / "benchmarks.csv"
    sha = digest(reference)
    # Only these three rows have independently tabulated flows for both variants.
    source = tmp_path / "three_cases.csv"
    inputs = (fixtures / "synthetic_catchments.csv").read_text(encoding="utf-8").splitlines()
    assert [line.split(",")[0] for line in inputs[1:4]] == ["NODE", "MIDPOINT", "DIRECT"]
    source.write_text("\n".join(inputs[:4]), encoding="utf-8")
    config = tmp_path / "project.json"
    config.write_text(
        json.dumps(
            {
                "schema": "regional-project-v1",
                "project_id": "synthetic",
                "output_dir": "review",
                "reviewed_catchments": {
                    "path": str(source),
                    "sha256": digest(source),
                    "review_evidence": "Synthetic method comparisons only",
                },
                "reviewed_rffe": None,
                "rffp_comparison": False,
                "requested_method_families": ["pilbara", "rffe"],
            }
        ),
        encoding="utf-8",
    )
    output = run_project(config)
    report = compare(output, reference, reference_sha256=sha, relative_tolerance=1e-9)
    assert report["failures"] == 0
    assert compare(output, reference, reference_sha256=sha, relative_tolerance=0)["failures"] != 0
    with pytest.raises(ValueError, match="digest"):
        compare(output, reference, reference_sha256="0" * 64, relative_tolerance=1e-9)
    partial = tmp_path / "partial.csv"
    partial.write_text("\n".join(reference.read_text().splitlines()[:-1]), encoding="utf-8")
    with pytest.raises(ValueError, match="Unmatched"):
        compare(output, partial, reference_sha256=digest(partial), relative_tolerance=1e-9)
    (output / "common_results.json").write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="Unsealed"):
        compare(output, reference, reference_sha256=sha, relative_tolerance=1e-9)
