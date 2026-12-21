"""CSV import contracts of the standalone RORB hydrograph plotter."""

import runpy
import sys
from collections.abc import Callable
from pathlib import Path
from typing import cast

import pandas as pd
import pytest

SCRIPT = Path(__file__).absolute().parents[2] / "ryan-scripts" / "RORB-python" / "hydrograph_extract_rorb_csv.py"
FILENAME = "Creek_01_ aep1_du12hourtp3.csv"
PREAMBLE = "RORBWin CSV Output File\nRefer output file for complete listing of inputs and outputs: case.out\n"
OUTLET = "Calculated hydrograph:  Outlet"
Importer = Callable[[Path, list[tuple[str, str]], str | None], tuple[pd.DataFrame, dict[str, str], str]]


@pytest.fixture
def import_data() -> Importer:
    return cast(Importer, runpy.run_path(str(SCRIPT))["import_data"])


def test_source_clock_increments_site_selection_and_export_columns(tmp_path: Path, import_data: Importer) -> None:
    original = (
        PREAMBLE + f"Inc, Time (hrs), Calculated hydrograph: , {OUTLET} \n"
        "7,1.125,9,-0.25\n8,1.25,10,4.125\n9,1.75,0,4.125\n"
    ).encode("utf-8-sig")
    source = tmp_path / FILENAME
    source.write_bytes(original)
    (tmp_path / FILENAME.replace("tp3", "tp30")).write_bytes(original)
    (tmp_path / FILENAME.replace("12hour", "24hour")).write_bytes(original)
    frame, labels, creek = import_data(tmp_path, [("aep1", "tp3")], OUTLET)
    assert labels == {"aep1": "1% AEP"}
    assert creek == "Creek"
    expected = pd.DataFrame(
        {
            "Inc": [7, 8, 9],
            "Time": [1.125, 1.25, 1.75],
            "Flow": [-0.25, 4.125, 4.125],
            "AEP": ["aep1"] * 3,
            "Duration": ["du12hour"] * 3,
            "TP": ["tp3"] * 3,
            "Source Filename": [FILENAME] * 3,
            "Creek Name": ["Creek"] * 3,
        }
    )
    pd.testing.assert_frame_equal(frame, expected, check_exact=True)
    assert source.read_bytes() == original


@pytest.mark.parametrize(
    ("preamble", "label"),
    [
        (PREAMBLE, "Calculated hydrograph:"),
        (PREAMBLE, ""),
        ("First line\nSecond line\n", "Flow"),
        ("RORBWin CSV Output File\nProject reference\n", OUTLET),
    ],
)
def test_single_series_accepts_legacy_headers(
    tmp_path: Path, import_data: Importer, preamble: str, label: str, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / FILENAME).write_text(f"{preamble}Inc,Time (hrs),{label}\n0,1,5\n", encoding="utf-8")
    frame, _, _ = import_data(tmp_path, [("aep1", "tp3")], None)
    assert frame[["Inc", "Time", "Flow"]].to_numpy().tolist() == [[0, 1, 5]]
    if not label:
        assert f"Using legacy CSV headings in {FILENAME}" in capsys.readouterr().out


@pytest.mark.parametrize("selection", [None, "Missing"])
def test_missing_or_ambiguous_selection_exits_one(
    tmp_path: Path, import_data: Importer, selection: str | None, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / FILENAME).write_text(
        PREAMBLE + f"Inc,Time (hrs),Calculated hydrograph:,{OUTLET}\n1,1,2,3\n", encoding="utf-8"
    )
    with pytest.raises(SystemExit) as error:
        import_data(tmp_path, [("aep1", "tp3")], selection)
    assert error.value.code == 1
    assert OUTLET in capsys.readouterr().out


def test_bad_numeric_file_reports_name_and_no_matching_data_exits_zero(
    tmp_path: Path, import_data: Importer, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / FILENAME).write_text(PREAMBLE + f"Inc,Time (hrs),{OUTLET}\n1,1,bad\n", encoding="utf-8")
    with pytest.raises(SystemExit) as error:
        import_data(tmp_path, [("aep1", "tp3")], OUTLET)
    assert error.value.code == 0
    out = capsys.readouterr().out
    assert FILENAME in out
    assert "bad" in out
    assert "No matching hydrograph data found." in out


def test_canonical_reader_supports_fortran_numbers_without_renumbering(tmp_path: Path, import_data: Importer) -> None:
    (tmp_path / FILENAME).write_text(
        PREAMBLE + f"Inc,Time (hrs),{OUTLET}\n3,5D-1,1.2345678901234567D+0\n", encoding="utf-8"
    )
    frame, _, _ = import_data(tmp_path, [("aep1", "tp3")], OUTLET)
    assert frame[["Inc", "Time", "Flow"]].to_numpy().tolist() == [[3, 0.5, 1.2345678901234567]]


@pytest.mark.parametrize(
    ("row", "code"),
    [("3,1,2", "invalid_sequence"), ("2,0,2", "invalid_sequence"), ("2,1,NA", "csv_record"), ("2,1", "csv_record")],
)
def test_invalid_rorb_rows_never_fall_back_to_partial_plot(
    tmp_path: Path, import_data: Importer, row: str, code: str, capsys: pytest.CaptureFixture[str]
) -> None:
    header = PREAMBLE + f"Inc,Time (hrs),{OUTLET}\n"
    (tmp_path / FILENAME).write_text(header + f"1,0,1\n{row}\n", encoding="utf-8")
    other = FILENAME.replace("tp3", "tp4")
    (tmp_path / other).write_text(header + "1,0,3\n", encoding="utf-8")
    frame, _, _ = import_data(tmp_path, [("aep1", "tp3"), ("aep1", "tp4")], OUTLET)
    assert frame["Source Filename"].tolist() == [other]
    assert f"{FILENAME}: {code} at line 5" in capsys.readouterr().out


def test_standalone_copy_can_import_without_pyrorb(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "pyrorb", None)
    namespace = runpy.run_path(str(SCRIPT))
    assert namespace["read_rorb_file"] is None
    import_data = cast(Importer, namespace["import_data"])
    (tmp_path / FILENAME).write_text(PREAMBLE + f"Inc,Time (hrs),{OUTLET}\n4,3,7\n", encoding="utf-8")
    frame, _, _ = import_data(tmp_path, [("aep1", "tp3")], OUTLET)
    assert frame[["Inc", "Time", "Flow"]].to_numpy().tolist() == [[4, 3, 7]]


def test_duplicate_named_series_never_selects_first_by_accident(
    tmp_path: Path, import_data: Importer, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / FILENAME).write_text(PREAMBLE + f"Inc,Time (hrs),{OUTLET},{OUTLET} \n1,1,2,3\n", encoding="utf-8")
    with pytest.raises(SystemExit) as error:
        import_data(tmp_path, [("aep1", "tp3")], OUTLET)
    assert error.value.code == 0
    assert f"{FILENAME}: csv_structure at line 3" in capsys.readouterr().out
