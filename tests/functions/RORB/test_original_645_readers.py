"""Check the published reader through Ryan Tools on one original 6.45 pair.

PyRORB owns the public manifest audit and exhaustive 490-event association sweep.
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

from ryan_library.functions.RORB.associations import compare_output_csv
from ryan_library.functions.RORB.readers import read_rorb_file

_DATA_ROOT = Path(__file__).parents[2] / "test_data" / "RORB" / "6.45-490-event-reader-example"


def test_original_645_501_row_output_csv_preserves_half_hour_offset() -> None:
    """Confirm source times disagree by +0.5 h; do not silently shift them."""
    stem = "RORB_14141_ aep10_du12hourtp1"
    out = read_rorb_file(_DATA_ROOT / f"{stem}.out")
    csv = read_rorb_file(_DATA_ROOT / f"{stem}.csv")
    assert out.kind == "standard_output"
    assert csv.kind == "hydrograph_csv"
    assert out.metadata["program_version"] == "6.45"
    assert out.metadata["engine_identity"] == "unverified_from_report_banner"
    assert out.section("hydrographs_1").valid
    assert csv.section("hydrographs").valid
    assert len(out.section("hydrographs_1").rows) == len(csv.section("hydrographs").rows) == 501
    assert out.section("hydrographs_1").source_decimal(0, "Time") == Decimal("0.00")
    assert csv.section("hydrographs").source_decimal(0, "Time (hrs)") == Decimal("0.500")
    comparison = compare_output_csv(out, csv)
    assert comparison["status"] == "mismatch"
    assert comparison["flows_match"] is True
    assert comparison["time_matches"] is False
    assert comparison["reference_filename_matches"] is True
    assert comparison["rows"] == 501
    assert comparison["csv_minus_output_hours"] == 0.5
