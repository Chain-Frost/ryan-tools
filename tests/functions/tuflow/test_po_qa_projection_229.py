"""Selected QA CSV reads retain the existing full-width header and clock semantics."""

# pyright: reportPrivateUsage=false

from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from ryan_library.functions.tuflow import po_timeseries_checks as checks


def _peak_config() -> checks.PeakCheckConfig:
    return checks.PeakCheckConfig(
        datatype_include=("flow", "H"),
        datatype_case_sensitive=False,
        location_include=("Bridge",),
        location_exclude=(),
        location_case_sensitive=False,
        warn_2hours=2.0,
        warn_1hour=1.0,
        flat_tol=1e-6,
    )


def test_qa_projection_matches_full_width_peak_results(tmp_path: Path) -> None:
    path = tmp_path / "Model_01p_00120m_TP01_PO.csv"
    path.write_text(
        "Dummy,Time,Flow,H,Flow,Flow,Velocity\n"
        "Dummy,Time,Bridge,Bridge,BRIDGE,Other,Bridge\n"
        "row,0,-1,20,0,inf,0\n"
        "row,1,0,-99999,4,inf,2\n"
        "row,2,3,21,2,inf,1\n",
        encoding="utf-8",
    )
    config = _peak_config()
    full, status, _ = checks._parse_po_csv(path)
    selected, selected_status, _ = checks._parse_po_csv(path, config=config)
    assert full is not None
    assert selected is not None
    assert status is selected_status is None
    assert full.df.shape[1] == 6
    assert selected.df.shape[1] == 4
    pd.testing.assert_frame_equal(selected.df, full.df.iloc[:, [0, 1, 2, 3]])
    pd.testing.assert_series_equal(selected.time_hours, full.time_hours)
    with patch.object(checks, "_parse_po_csv", return_value=(full, None, False)):
        expected = checks.analyze_peak_csv(path, config)
    assert checks.analyze_peak_csv(path, config) == expected


@pytest.mark.parametrize(
    ("content", "expected_status"),
    [
        (
            "Dummy,Time,Flow,Flow\nDummy,Time,Other,Other2\nrow,0,2,3\nrow,1,2\n",
            "MALFORMED_ROW",
        ),
        (
            "Dummy,Time,Flow\nDummy,Time,Other\nrow,0,2\nrow,0,3\n",
            "INVALID_TIME_AXIS",
        ),
    ],
)
def test_no_match_does_not_hide_bad_source(tmp_path: Path, content: str, expected_status: str) -> None:
    path = tmp_path / "Model_01p_00120m_TP01_PO.csv"
    path.write_text(content, encoding="utf-8")
    rows = checks.analyze_peak_csv(path, _peak_config())
    assert len(rows) == 1
    assert rows[0].status == expected_status
    assert rows[0].input_health == "INVALID"
