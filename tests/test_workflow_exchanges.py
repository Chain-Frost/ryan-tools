"""Exercise actual engineering handoffs using the published synthetic examples."""

import json
from hashlib import sha256
from math import fsum
from pathlib import Path

import pytest

from examples.engineering.ifd_to_tuflow_storm import EVENT, export_storm, read_rainfall
from examples.engineering.ifd_to_tuflow_storm import SOURCE as SYNTHETIC_IFD
from examples.engineering.rectangular_critical_depth import compare_depths
from examples.engineering.screen_pipe_sizes import screen_sizes
from examples.engineering.tuflow_to_crossing import SOURCE as SYNTHETIC_PO
from examples.engineering.tuflow_to_crossing import assess_crossing


def test_ifd_event_retains_source_units_label_and_mass(tmp_path: Path) -> None:
    pytest.importorskip("pytuflow")
    control = export_storm(SYNTHETIC_IFD, tmp_path / "bundle")
    hours, depths = read_rainfall(control)
    assert hours == pytest.approx((0, 0.25, 0.5, 0.75, 1, 1.25))
    assert depths == pytest.approx((0, 12, 6, 3, 3, 0))
    assert fsum(depths) / 1000 * 1_000_000 == pytest.approx(24_000)

    manifest = json.loads((control.parent / "manifest.json").read_text(encoding="utf-8"))
    event = manifest["events"][EVENT]
    assert manifest["rainfall_kind"] == "gross"
    assert event["curve"]["source_sha256"] == sha256(SYNTHETIC_IFD.read_bytes()).hexdigest()
    assert event["curve"]["aep"] == "1% AEP"
    assert event["curve"]["original_unit"] == "mm/h"
    assert event["gross_total_mm"] == pytest.approx(24)


def test_crossing_uses_same_timestep_and_keeps_event_source() -> None:
    result = assess_crossing(SYNTHETIC_PO)
    assert result.scenario_name == "Demo_01p_0060m_TP01"
    assert result.aep_percent == 1.0
    assert result.source == str(SYNTHETIC_PO.absolute())
    assert result.notes is not None
    assert "0.25 model h" in result.notes
    assert "m³/s" in result.notes
    assert "metres AHD" in result.notes
    assert result.tailwater_was_event_override
    assert result.tailwater_override_elevation == pytest.approx(10.2)
    assert result.hydraulic_result.total_discharge == pytest.approx(6)
    assert result.hydraulic_result.group_results[0].barrel_discharge == pytest.approx(2)
    assert result.hydraulic_result.headwater_elevation == pytest.approx(11.210, abs=0.001)


def test_crossing_rejects_missing_level_at_peak(tmp_path: Path) -> None:
    incomplete = tmp_path / SYNTHETIC_PO.name
    source = SYNTHETIC_PO.read_text(encoding="utf-8")
    incomplete.write_text(source.replace("0.25,6,10.2", "0.25,6,-99999"), encoding="utf-8")
    with pytest.raises(ValueError, match="downstream level observed at the discharge peak"):
        assess_crossing(incomplete)


def test_english_design_flow_retains_failed_option_and_high_head_warning() -> None:
    result = screen_sizes()
    selected, rejected = result.assessments
    assert result.recommended is selected
    assert selected.candidate.name == "1200 mm"
    assert rejected.candidate.name == "600 mm"
    assert not rejected.passed
    good, bad = selected.scenario_results[0], rejected.scenario_results[0]
    assert good.hydraulic_result.total_discharge == pytest.approx(35 * 0.3048**3)
    assert good.hydraulic_result.headwater_elevation == pytest.approx(10.763, abs=0.001)
    assert bad.hydraulic_result.headwater_elevation == pytest.approx(12.074, abs=0.001)
    assert "inlet_control_high_head_extension" in bad.warning_codes


def test_rectangular_critical_depth_uses_flow_per_unit_width() -> None:
    assert compare_depths() == pytest.approx((6**2 / (2**2 * 9.80665)) ** (1 / 3))
