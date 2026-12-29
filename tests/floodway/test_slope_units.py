"""Explicit formation slope units, conversion, and retained provenance."""

import json
from pathlib import Path

from ryan_library.classes.floodway import FloodwayZone
from ryan_library.functions.hydrology.units import Quantity


def test_config_mrwa_calculation_and_report_parity(tmp_path: Path) -> None:
    from ryan_library.classes.floodway import (
        FloodwayScenarioHydraulics,
        RoadwaySegmentHydraulicState,
        RoadwaySegmentState,
    )
    from ryan_library.functions.floodway import (
        export_floodway_formation_json,
        load_floodway_formation,
    )
    from ryan_library.functions.floodway.export import floodway_scenario_record
    from ryan_library.orchestrators.floodway import assess_floodway_hydraulics

    canonical_path = tmp_path / "canonical.json"
    canonical_path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "name": "Test",
                "zones": [{"zone": "D", "slope": 0.03, "roughness_manning_n": 0.015}],
            }
        ),
        encoding="utf-8",
    )
    source = tmp_path / "slope.toml"
    source.write_text(
        'schema_version=1\nname="Test"\n[[zones]]\nzone="D"\nslope=30\nslope_unit="m/km"\nroughness_manning_n=0.015\n',
        encoding="utf-8",
    )
    canonical = load_floodway_formation(canonical_path)
    formation = load_floodway_formation(source)
    exported = export_floodway_formation_json(formation, tmp_path / "roundtrip.json")
    reloaded = load_floodway_formation(exported)
    assert reloaded == formation
    assert reloaded.zones[0].slope_declaration is not None
    assert reloaded.zones[0].slope_declaration.supplied == Quantity(30, "m/km")
    hydraulics = FloodwayScenarioHydraulics(
        "Test",
        None,
        101,
        99,
        2.5,
        (RoadwaySegmentHydraulicState(0, 0, 1, 0.5, 1, 1, 100, 1, 0, 2.5, 2.5, RoadwaySegmentState.FREE_UNSUBMERGED),),
    )
    result = assess_floodway_hydraulics(hydraulics, formation)
    baseline = assess_floodway_hydraulics(hydraulics, canonical)
    assert result.zone_assessments == baseline.zone_assessments
    assert result.slope_declarations == ((FloodwayZone.PAVEMENT, Quantity(0.03, "m/m")),)
    record = floodway_scenario_record(result)
    assert record.pop("slope_declarations") == [
        {"zone": "D", "source_value": 30, "source_unit": "m/km", "effective_value": 0.03, "effective_unit": "m/m"}
    ]
    assert record == floodway_scenario_record(baseline)
