"""Check rainfall event assembly and temporal-pattern preflight with synthetic inputs."""

from __future__ import annotations

from dataclasses import dataclass
from types import SimpleNamespace

import pytest

from ryan_library.functions.hydrology.rainfall_loss_screening import LossSpec, ScreeningStatus, screen_arr_events
from ryan_library.orchestrators.hydrology.rainfall_loss_workflow import (
    assemble_arr_events,
    assemble_bom_events,
    preflight_temporal_pattern_durations,
)


@dataclass(frozen=True)
class _Probability:
    label: str


class _BoM:
    probabilities = (_Probability("20%"), _Probability("1%"))
    durations_min = (60, 1440)

    def depth_mm_at(self, duration_min: int, probability: object, *, convert_intensity: bool) -> float:
        assert convert_intensity
        assert isinstance(probability, _Probability)
        assert probability.label
        return 23.0 if duration_min == 60 else 37.0


class _Provider:
    def patterns(self, duration: int, aep_name: str, output_notation: str = "aep") -> list[object]:
        assert aep_name
        assert output_notation
        if duration == 60:
            return []
        return [
            SimpleNamespace(
                source="point", region="west", event_id=100, tp_number=1, timestep=60, increments=[100 / 24] * 24
            )
        ]


def test_arr_full_storm_il_override_when_engine_omits_negligible_preburst() -> None:
    """An omitted preburst cannot turn a small positive excess into DROP."""
    pattern = SimpleNamespace(event_id=4, tp_number=1, timestep=60, increments=[100], source="point", region="west")
    event = SimpleNamespace(
        aep_name="1%",
        duration=60,
        depth_point=29.9,
        depth_areal=29.9,
        arf=1.0,
        initial_loss=29.8505,
        continuing_loss=0.0,
        patterns=[pattern],
        preburst=None,
        cc_scenario=None,
    )
    full_il = LossSpec(30.0, continuing_loss_mm_per_hour=0.0)
    ratios: dict[tuple[str, int, str | None], float | None] = {("1%", 60, None): 0.005}

    screened = screen_arr_events([event], default_losses=full_il, complete_storm=True, source_preburst_ratios=ratios)
    assert screened[0].status == ScreeningStatus.POSITIVE
    assert screened[0].excess_mm == pytest.approx(0.0495)
    bundle = assemble_arr_events(
        [event],
        losses_by_aep={},
        default_losses=full_il,
        continuing_loss_timing="full_increment",
        complete_storm=True,
        source_preburst_ratios=ratios,
    )
    assert bundle.patterns[0].excess_mm == pytest.approx(0.0495)
    assert bundle.rainfall["1%", 60, None][-1].startswith("IL 29.8505; CL 0")
    assert event.initial_loss == pytest.approx(29.8505)
    assert full_il.initial_loss_mm == 30.0

    # The historical explicitly burst-only override contract remains unchanged.
    burst_only = screen_arr_events([event], default_losses=full_il, complete_storm=False)
    assert burst_only[0].status == ScreeningStatus.ZERO


def test_orchestrator_arr_records_arfs_and_tp_region() -> None:
    pattern = SimpleNamespace(
        source="point",
        region="Rangelands West",
        event_id=17,
        tp_number=1,
        timestep=60,
        increments=[100],
    )
    source = SimpleNamespace(
        aep_name="1%",
        duration=60,
        depth_point=42.0,
        arf=0.8,
        depth_areal=33.6,
        initial_loss=30.0,
        continuing_loss=5.0,
        patterns=[pattern],
        preburst=None,
        cc_scenario="2050_SSP2",
    )
    bundle = assemble_arr_events(
        [source],
        default_losses=None,
        losses_by_aep={},
        continuing_loss_timing="full_increment",
    )
    assert len(bundle.patterns) == 1
    assert bundle.rainfall["1%", 60, "2050_SSP2"] == (42.0, 33.6, 0.8, None, "ARR IL 30; CL 5")
    assert bundle.pattern_sets == ("point: Rangelands West",)


def test_orchestrator_bom_applies_arf_before_screening() -> None:
    bundle = assemble_bom_events(
        _BoM(),
        aeps={"20%"},
        durations={60, 1440},
        temporal_patterns=_Provider(),
        losses_by_aep={"20%": LossSpec(30, continuing_loss_mm_per_hour=0)},
        default_losses=None,
        arf_by_event={("20%", 60): 1.0, ("20%", 1440): 0.5},
        rainfall_multiplier=1,
        preburst_depth_mm=None,
    )
    assert len(bundle.patterns) == 2
    assert all(s.status == ScreeningStatus.ZERO for s in bundle.patterns)
    assert bundle.rainfall["20%", 1440, None] == (37.0, 18.5, 0.5, None, "IL 30; CL 0")


def test_tp_preflight_groups_unsupported_durations_without_inventing_zeroes() -> None:
    """All AEP bands missing 5-min data must be one omitted duration, not 2 DROP rows."""
    from pytuflow.arr.exceptions import ArrError

    class Patterns:
        def patterns(self, duration: int, aep_name: str, output_notation: str = "aep") -> list[object]:
            assert aep_name
            assert output_notation == "aep"
            if duration == 5:
                msg = "No point temporal pattern available for duration 5.0 min, AEP band 'frequent'."
                raise ArrError(msg)
            if duration == 30:
                return [SimpleNamespace(source="point", region="Rangelands West")]
            return [SimpleNamespace(source="areal", region="Rangelands West")]

    outcome = preflight_temporal_pattern_durations(
        Patterns(),
        durations=[5, 30, 60],
        aeps=["63.2%", "1%"],
        area_km2=350,
        allow_point_fallback=True,
    )
    assert outcome.included_durations == (30, 60)
    assert outcome.omitted_durations == (5,)
    assert outcome.point_fallback_durations == (30,)
    assert outcome.missing_bands[5] == ("frequent", "rare")

    no_fallback = preflight_temporal_pattern_durations(
        Patterns(),
        durations=[5, 30, 60],
        aeps=["63.2%", "1%"],
        area_km2=350,
        allow_point_fallback=False,
    )
    assert no_fallback.included_durations == (60,)
    assert no_fallback.omitted_durations == (5, 30)
    assert no_fallback.point_fallback_durations == ()


def test_tp_preflight_point_only_is_expected_for_small_catchments() -> None:
    class Patterns:
        def patterns(self, duration: int, aep_name: str, output_notation: str = "aep") -> list[object]:
            assert duration == 60
            assert aep_name == "1%"
            assert output_notation == "aep"
            return [SimpleNamespace(source="point", region="Rangelands West")]

    outcome = preflight_temporal_pattern_durations(
        Patterns(),
        durations=[60],
        aeps=["1%"],
        area_km2=0,
    )
    assert outcome.included_durations == (60,)
    assert outcome.point_fallback_durations == ()


def test_preflight_preserves_deliberate_short_duration_point_tps() -> None:
    """Shorter-than-areal-start point TPs are not an areal fallback."""
    from pytuflow.arr.exceptions import ArrError

    class ArealDurations:
        empty = False

        def __getitem__(self, column: str) -> SimpleNamespace:
            assert column == "duration"
            return SimpleNamespace(min=lambda: 60)

    class Patterns:
        areal_tp = ArealDurations()

        def patterns(self, duration: int, aep_name: str, output_notation: str = "aep") -> list[object]:
            assert aep_name
            assert output_notation == "aep"
            if duration == 5:
                msg = "No point temporal pattern available for duration 5.0 min, AEP band 'frequent'."
                raise ArrError(msg)
            source = "point" if duration in {30, 120} else "areal"
            return [SimpleNamespace(source=source)]

    provider = Patterns()
    accepted = preflight_temporal_pattern_durations(
        provider,
        durations=[5, 30, 120, 180],
        aeps=["63.2%", "1%"],
        area_km2=350,
        allow_point_fallback=True,
    )
    assert accepted.included_durations == (30, 120, 180)
    assert accepted.omitted_durations == (5,)
    assert accepted.point_fallback_durations == (120,)

    disabled = preflight_temporal_pattern_durations(
        provider,
        durations=[5, 30, 120, 180],
        aeps=["63.2%", "1%"],
        area_km2=350,
        allow_point_fallback=False,
    )
    assert disabled.included_durations == (30, 180)
    assert disabled.omitted_durations == (5, 120)
