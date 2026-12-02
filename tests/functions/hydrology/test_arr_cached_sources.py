"""Genuine cached ARR source extracts, separate from synthetic SSP and hydraulic tests.

Source: TUFLOW-Support/PyTuflow at 0121101650fd8e931af8d09cadb23bd43f6fefbd.
The baseline response and ECsouth pattern archives are region-matched. The separate
NSW climate response lacks TP/preburst layers and is not treated as the same site.
Only the retained source data are used, not live downloads.
"""

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from ryan_library.functions.hydrology.arr_user_climate_losses import user_loss_adjustments
from ryan_library.functions.hydrology.rainfall_loss_screening import LossSpec, ScreeningStatus
from ryan_library.orchestrators.hydrology.rainfall_loss_workflow import assemble_arr_events

FIXTURES = Path(__file__).parent / "fixtures" / "arr_cached"


@pytest.mark.parametrize(("year", "depths"), [(1990, (74.5, 207.0)), (2030, (88.3, 229.9))])
def test_genuine_cached_response_and_point_areal_patterns(
    year: int, depths: tuple[float, float], tmp_path: Path
) -> None:
    api = pytest.importorskip("pytuflow.arr.api_client")
    config_module = pytest.importorskip("pytuflow.arr.config")
    engine_module = pytest.importorskip("pytuflow.arr.engine")
    response = api.ArrApiResponse(json.loads((FIXTURES / "baseline.json").read_text(encoding="utf-8")))
    config = config_module.ArrConfig.from_dict(
        {
            "site": {
                "name": "cached NSW response",
                "latitude": -29.573,
                "longitude": 152.648,
                "catchment_area": 100.0,
            },
            "ifd": {"baseline_year": year},
            "events": {"aep": ["1%"], "duration": [60, 720], "output_notation": "aep"},
            "complete_storm": True,
            "preburst": {"percentile": "50%", "pattern_method": "constant", "pattern_duration": 1.0},
            "losses": {"user_initial_loss": 30.0, "user_continuing_loss": 5.0},
            "temporal_patterns": {
                "point_tp_csv": str(FIXTURES / "point.csv"),
                "areal_tp_csv": str(FIXTURES / "areal.csv"),
            },
            "output": {"path": str(tmp_path)},
        }
    )
    events = engine_module.ArrEngine(config, response).run()
    assert len(events) == 2
    assert [event.depth_point for event in events] == pytest.approx(depths)
    assert [len(event.patterns) for event in events] == [10, 10]
    assert {pattern.source for pattern in events[0].patterns} == {"point"}
    assert {pattern.source for pattern in events[1].patterns} == {"areal"}
    assert all(event.preburst is not None for event in events)
    base = LossSpec(30.0, continuing_loss_mm_per_hour=5.0)
    adjustments = user_loss_adjustments(
        events,
        default_losses=base,
        losses_by_aep={},
        reference_year=year,
        factor_provider=response.climate_change_loss_factors,
        complete_storm=True,
    )
    assert len(adjustments) == 2
    assert all(value.base == value.effective == base for value in adjustments.values())
    result = assemble_arr_events(
        events,
        losses_by_aep={},
        default_losses=None,
        event_loss_adjustments=adjustments,
        continuing_loss_timing="full_increment",
        complete_storm=True,
    )
    assert len(result.patterns) == 20
    assert all(item.status != ScreeningStatus.UNRESOLVED for item in result.patterns)


@pytest.mark.parametrize(("year", "il_factor", "cl_factor"), [(1990, 1.03, 1.06), (2030, 1.03 / 1.02, 1.06 / 1.05)])
def test_genuine_cached_climate_loss_table(year: int, il_factor: float, cl_factor: float) -> None:
    api = pytest.importorskip("pytuflow.arr.api_client")
    response = api.ArrApiResponse(json.loads((FIXTURES / "climate.json").read_text(encoding="utf-8")))
    baseline = SimpleNamespace(aep_name="1%", duration=60, cc_scenario=None, preburst=None)
    scenario = SimpleNamespace(aep_name="1%", duration=60, cc_scenario="2050_SSP2", preburst=None)
    base = LossSpec(30.0, continuing_loss_mm_per_hour=5.0)
    adjustments = user_loss_adjustments(
        [baseline, scenario],
        default_losses=base,
        losses_by_aep={},
        reference_year=year,
        factor_provider=response.climate_change_loss_factors,
        complete_storm=False,
    )
    assert adjustments["1%", 60, None].effective == base
    adjusted = adjustments["1%", 60, "2050_SSP2"]
    assert adjusted.il_multiplier == pytest.approx(il_factor)
    assert adjusted.cl_multiplier == pytest.approx(cl_factor)
    assert adjusted.effective.initial_loss_mm == pytest.approx(30.0 * il_factor)
    assert adjusted.effective.continuing_loss_mm_per_hour == pytest.approx(5.0 * cl_factor)
