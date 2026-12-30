"""Robustness tests for TUFLOW processors using the Example Model Dataset."""

from __future__ import annotations

import csv
from collections.abc import Callable
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest

from ryan_library.classes.suffixes_and_dtypes import SuffixesConfig
from ryan_library.processors.tuflow.base_processor import BaseProcessor
from ryan_library.processors.tuflow.processor_collection import ProcessorCollection
from tests.processors.tuflow.fixture_contract_assertions import assert_declared_outcome, load_declared_cases

DECLARED_CASES = load_declared_cases()

# Format limitations and empty source data outside the bounded #228 contract.
EXPECTED_REJECTIONS = {
    **{f"EG02_{run:03}_POMM.csv": "summary labels without any location columns" for run in (12, 13, 14)},
    **{f"EG04_{run:03}.hpc.tlf": "HPC step log without a run completion record" for run in range(1, 5)},
    "EG11_007_1d_L.csv": "unsupported BB LC 1 and BB LC 2 bridge coefficients",
    "EG11_012_1d_L.csv": "unsupported BC LC arch bridge coefficient mixed with channel losses",
    "EG02_013_PO.csv": "malformed file - empty",
    "EG02_014_PO.csv": "malformed file - empty",
    "EG08_011_1d_ccA_L.dbf": "empty file",
    "EG08_012_1d_ccA_L.dbf": "empty file",
    "EG08_013_1d_ccA_L.dbf": "empty file",
    "EG11_005_1d_ccA_L.dbf": "empty file",
    "EG11_006_1d_ccA_L.dbf": "empty file",
    "EG11_006_1d_H.csv": "singular node values (N1, N2) instead of pipe ends (US, DS)",
    "EG08_010_Results.gpkg": "empty 1d_ccA_L layer",
    "EG08_011_Results.gpkg": "empty 1d_ccA_L layer",
    "EG08_012_Results.gpkg": "empty 1d_ccA_L layer",
    "EG08_013_Results.gpkg": "empty 1d_ccA_L layer",
    "EG11_005_Results.gpkg": "empty 1d_ccA_L layer",
    "EG11_006_Results.gpkg": "empty 1d_ccA_L layer",
    "EG08_013.eof": "missing CULVERT AND PIPE DATA section",
    "EG11_002.eof": "missing CULVERT AND PIPE DATA section",
    "EG11_005.eof": "missing CULVERT AND PIPE DATA section",
    "EG11_006.eof": "missing CULVERT AND PIPE DATA section",
    "EG11_007.eof": "missing CULVERT AND PIPE DATA section",
}

EG11_CSV = "tuflow/TUFLOW_Example_Model_Dataset/EG11/plot/csv"


@pytest.fixture(scope="module")
def tuflow_test_data(project_test_data: Callable[[str], Path]) -> Path:
    """Return the path to the TUFLOW Example Model Dataset."""
    return project_test_data("tuflow/TUFLOW_Example_Model_Dataset")


@pytest.fixture(scope="module")
def corpus_files(tuflow_test_data: Path) -> tuple[Path, ...]:
    """Discover registered inputs once for both portions of the corpus check."""
    suffixes = tuple(SuffixesConfig.get_instance().suffix_to_type)
    files = tuple(
        sorted(path for path in tuflow_test_data.rglob("*") if path.name.endswith(suffixes) and path.is_file())
    )
    assert files, f"No processable files found in {tuflow_test_data}"
    return files


@pytest.mark.parametrize("fixture_name", DECLARED_CASES)
def test_real_fixture_matches_declared_outcome(corpus_files: tuple[Path, ...], fixture_name: str) -> None:
    """Apply the full contract exactly once to each explicitly declared input."""
    matches = [path for path in corpus_files if path.name == fixture_name]
    assert len(matches) == 1, f"Expected one registered corpus input named {fixture_name}, found {matches}"
    processor = BaseProcessor.from_file(matches[0])
    processor.process()
    assert_declared_outcome(processor, DECLARED_CASES[fixture_name])


def _expected_rejection(path: Path) -> str | None:
    """Identify empty structure maxima independently of the production parser."""
    if path.name.endswith("_SHmx.csv"):
        with path.open(encoding="utf-8-sig", newline="") as stream:
            rows = csv.reader(stream)
            header = next(rows)
            values = [float(value) for row in rows for value in row[2:]]
        assert header[1] == "ID (Lowest)", f"Unexpected SHmx header in {path}"
        assert values, f"Unexpected SHmx layout in {path}"
        if all(value == -99999 for value in values):
            return "only missing-value sentinels in the source hydraulic fields"
    return EXPECTED_REJECTIONS.get(path.name)


def test_smoke_process_undeclared_files(tuflow_test_data: Path, corpus_files: tuple[Path, ...]) -> None:
    """Process every other registered input and surface outcomes without a declared contract."""
    discovered_names = {path.name for path in corpus_files}
    missing = sorted(EXPECTED_REJECTIONS.keys() - discovered_names)
    assert not missing, f"Expected rejected corpus inputs missing from discovery: {missing}"

    failures: list[str] = []
    for path in corpus_files:
        if path.name in DECLARED_CASES:
            continue

        relative_path = path.relative_to(tuflow_test_data).as_posix()
        try:
            processor = BaseProcessor.from_file(path)
            processor.process()
            if reason := _expected_rejection(path):
                assert not processor.processed, f"Unexpected success for expected rejection ({reason})"
                assert processor.df.empty, f"Retained rows after expected rejection ({reason})"
            else:
                assert processor.processed, (
                    f"Expected processed rows, got processed={processor.processed}, rows={len(processor.df)}, "
                    f"input_health={processor.input_health}, size={path.stat().st_size} bytes"
                )
                assert not processor.df.empty, "Successful processing returned no rows"
        except Exception as exc:
            failures.append(f"{relative_path}: {type(exc).__name__}: {exc}")

    assert not failures, f"Corpus processing failed for {len(failures)} files:\n" + "\n".join(failures)


@pytest.mark.parametrize(
    ("processed", "has_data", "message"),
    [
        (False, False, "rejected"),
        (True, False, "no processed rows"),
        (True, True, "Runcode"),
    ],
)
def test_supported_manifest_case_rejects_false_success(processed: bool, has_data: bool, message: str) -> None:
    """EG01_007 must fail its contract when it is dropped, empty or misidentified."""
    processor = MagicMock(spec=BaseProcessor)
    processor.processed = processed
    processor.df = (
        pd.DataFrame({"Runcode": ["wrong_run"], "EndStatus": ["Simulation FINISHED"]}) if has_data else pd.DataFrame()
    )
    with pytest.raises(AssertionError, match=message):
        assert_declared_outcome(processor, DECLARED_CASES["EG01_007.tlf"])


def test_rejected_manifest_case_cannot_retain_processed_rows() -> None:
    """A rejected input must not expose stale data as usable measurements."""
    processor = MagicMock(spec=BaseProcessor)
    processor.processed = False
    processor.df = pd.DataFrame({"Value": [1.0]})
    with pytest.raises(AssertionError, match="retained rows"):
        assert_declared_outcome(processor, DECLARED_CASES["EG02_012_PO.csv"])


def _eg11_collection(project_test_data: Callable[[str], Path], formats: tuple[str, ...]) -> ProcessorCollection:
    collection = ProcessorCollection()
    for result_format in formats:
        path = project_test_data(f"{EG11_CSV}/EG11_001_1d_{result_format}.csv")
        processor = BaseProcessor.from_file(path)
        processor.process()
        assert processor.processed, f"Could not process {path.name}"
        assert not processor.df.empty, f"No processed rows in {path.name}"
        collection.add_processor(processor)
    return collection


def test_integration_collection_timeseries(project_test_data: Callable[[str], Path]) -> None:
    """Combine water levels, discharge and velocity for a shared channel and timestep."""
    collection = _eg11_collection(project_test_data, ("H", "Q", "V"))
    combined = collection.combine_1d_timeseries().set_index(["internalName", "Chan ID", "Time"])
    assert len(combined) == 543  # 3 source channels, each with 181 timesteps.
    assert combined.index.is_unique

    # EG11_001 1D H, Q and V CSVs, source row 61 at 1 h.
    row = combined.loc[("EG11_001", "FC01.1_R", 1.0), ["US_H", "DS_H", "Q", "V"]]
    assert row.to_numpy().tolist() == pytest.approx([49.4892, 47.3626, 44.811, 7.684])


def test_integration_collection_maximums(project_test_data: Callable[[str], Path]) -> None:
    """Join channel maxima with upstream and downstream node maxima."""
    collection = _eg11_collection(project_test_data, ("Cmx", "Nmx"))
    combined = collection.combine_1d_maximums().set_index(["internalName", "Chan ID"])
    assert len(combined) == 3
    assert combined.index.is_unique
    assert "Time" not in combined.columns

    # EG11_001 Cmx channel FC01.1_R and Nmx nodes FC01.1_R.1 and FC01.1_R.2.
    row = combined.loc[("EG11_001", "FC01.1_R"), ["Q", "V", "US_h", "DS_h"]]
    assert row.to_numpy().tolist() == pytest.approx([44.818, 7.6848, 49.4900, 47.3632])
