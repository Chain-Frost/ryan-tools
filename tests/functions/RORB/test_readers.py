"""Ryan Tools DataFrame, saved-setting fixture and compatibility contracts.

Canonical grammar tests live in PyRORB's tests/test_rorb_reader_contract.py.
"""

import ast
from pathlib import Path

import pytest

from ryan_library.functions.RORB.read_rorb_files import parse_batch_output, read_hydrograph_csv
from ryan_library.functions.RORB.readers import read_rorb_file


def batch_text(row: str = "1 24 hour 20% 2 100 0.9 12") -> str:
    return (
        "RORBWin Batch Run Summary\nProgram version 6.45\n"
        "Parameters: kc = 10 m = 0.8\n"
        "Loss parameters Initial loss (mm) Cont. loss (mm/h)\n20 2\n"
        "Peak Description\n01 Calculated hydrograph: Outlet\n\n"
        " Run Duration AEP TPat Rain(mm) ARF Peak0001\n"
        + row
        + "\nRun, Representative hydrograph\n1 dur24hour_aep20tp2.out\n"
        "Elapsed Run Time (hh:mm:ss) = 00:00:01\n"
    )


def csv_text(name: str = " aep20_du24hourtp2", values: str = "0,1,0\n1,2,12\n2,3,0\n") -> str:
    return (
        "RORBWin CSV Output File\n"
        f"Refer output file for complete listing of inputs and outputs: {name}.out\n"
        "Inc,Time (hrs),Calculated hydrograph: Outlet\n" + values
    )


def write(tmp_path: Path, content: str, name: str = "model_batch.out") -> Path:
    path = tmp_path / name
    path.write_text(content, encoding="utf-8")
    return path


@pytest.mark.parametrize(
    "bad",
    [
        "1 BAD hour 20% 2 100 0.9 12",
        "1 24 bananas 20% 2 100 0.9 12",
        "1 24 hour 20% 2 100 0.9 12garbage",
        "1 24 hour 20% 2 100 0.9 NaN",
        "1 24 hour 20% 2 100 0.9 ********",
        "1 24 hour 20% 2 100",
        "1 24 hour 200% 2 100 0.9 12",
        "1 24 hour 20 2 100 0.9 12",
    ],
)
def test_bad_batch_rows_are_diagnosed_not_silently_dropped(tmp_path: Path, bad: str) -> None:
    path = write(tmp_path, batch_text("1 24 hour 20% 1 100 0.9 12\n" + bad))
    document = read_rorb_file(path)
    assert document.status == "invalid"
    assert not document.section("runs").valid
    assert any(d.code == "run_record" and d.line == 11 for d in document.diagnostics)
    with pytest.raises(ValueError):
        parse_batch_output(path)


def test_missing_parameters_are_null_not_defaults(tmp_path: Path) -> None:
    content = batch_text().replace("Parameters: kc = 10 m = 0.8\n", "")
    path = write(tmp_path, content)
    table = parse_batch_output(path)
    assert table.loc[0, "kc"] is None
    assert table.loc[0, "ROC"] is None
    assert table.loc[0, "csv"] is None


@pytest.mark.parametrize(
    "rows",
    [
        "0,0,0\n1,1,NaN\n",
        "0,0,0\n1,1,12junk\n",
        "0,0,0\n1,1\n",
        "0,0,0\n2,1,12\n",
        "0,1,0\n1,0,12\n",
        "0,0,0\n1,1,1e999\n",
    ],
)
def test_csv_rejects_bad_records(tmp_path: Path, rows: str) -> None:
    path = write(tmp_path, csv_text(values=rows), "hydro.csv")
    assert read_rorb_file(path).status == "invalid"
    with pytest.raises(ValueError):
        read_hydrograph_csv(path)


def test_csv_preserves_increment_and_time_without_certifying_completion(tmp_path: Path) -> None:
    path = write(tmp_path, csv_text(), "hydro.csv")
    doc = read_rorb_file(path)
    assert doc.status == "partial"
    assert doc.section("hydrographs").rows[0]["Time (hrs)"] == 1
    assert doc.section("hydrographs").rows[0]["Inc"] == 0
    assert "Inc" not in read_hydrograph_csv(path).columns


def test_saved_settings_candidates_remain_explicitly_unverified() -> None:
    path = Path(__file__).parents[2] / "test_data/RORB/example-par-file.par"
    doc = read_rorb_file(path)
    assert doc.kind == "saved_settings"
    assert doc.status == "partial"
    assert doc.section("parameter_candidates").rows[0]["active"] is None
    assert any("Do not use" in d.message for d in doc.diagnostics)


def test_unknown_saved_settings_layout_is_not_guessed(tmp_path: Path) -> None:
    source = Path(__file__).parents[2] / "test_data/RORB/example-par-file.par"
    text = source.read_text().replace("EnsARR16", "AnotherMode")
    document = read_rorb_file(write(tmp_path, text, "another.par"))
    assert document.status == "unsupported"
    assert not document.sections


def test_minimal_reader_sources_remain_python_311_syntax() -> None:
    """Legacy import modules must retain Python 3.11 syntax."""
    source_root = Path(__file__).parents[3] / "ryan_library" / "functions" / "RORB"
    modules = (
        "reader_types.py",
        "readers.py",
        "output_reader.py",
        "result_readers.py",
        "parameter_reader.py",
        "associations.py",
    )
    for name in modules:
        source = source_root / name
        ast.parse(source.read_text(encoding="utf-8"), filename=str(source), feature_version=(3, 11))
