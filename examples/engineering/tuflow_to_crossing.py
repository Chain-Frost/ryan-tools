"""Assess a synthetic crossing at one TUFLOW discharge and its coincident tailwater.

The example assumes m³/s, model hours, and metres AHD for both the modelled
tailwater and the culvert invert levels. Positive flow is the direction of the
culvert solve. The run represents one 1% AEP, 60-minute event and one temporal
pattern. No TUFLOW executable or hydraulic model files are required.
"""

from math import isfinite
from pathlib import Path

from ryan_crossings.classes.culvert.crossing import (
    CircularBarrelDefinition,
    CrossingDefinition,
    CulvertGroupDefinition,
    CulvertMaterialName,
)
from ryan_crossings.classes.culvert.event import EventDefinition
from ryan_crossings.classes.culvert.results import ScenarioResult
from ryan_tuflow.classes.tuflow_string_classes import TuflowStringParser

from ryan_library.functions.tuflow.flood_wave import load_po_wave_measurement
from ryan_library.orchestrators.culvert.events import materialize_event_scenarios
from ryan_library.orchestrators.culvert.solve import solve_crossing_scenario

SOURCE = Path(__file__).with_name("Demo_01p_0060m_TP01_PO.csv")
FLOW_LOCATION = "Culvert"
TAILWATER_LOCATION = "Downstream"


def assess_crossing(source: Path) -> ScenarioResult:
    """Solve the example geometry at the earliest observed positive flow maximum."""
    flow = load_po_wave_measurement(source, "Flow", locations=(FLOW_LOCATION,))
    level = load_po_wave_measurement(source, "Water Level", locations=(TAILWATER_LOCATION,))
    discharges = flow.records[FLOW_LOCATION]
    if flow.hours != level.hours or not discharges or not all(map(isfinite, discharges)):
        msg = "Require a shared model-hour clock and complete flow observations."
        raise ValueError(msg)
    peak = max(discharges)
    if peak <= 0:
        msg = "Require an observed positive discharge in the culvert flow direction."
        raise ValueError(msg)
    sample = discharges.index(peak)
    tailwater = level.records[TAILWATER_LOCATION][sample]
    if not isfinite(tailwater):
        msg = "Require a downstream level observed at the discharge peak."
        raise ValueError(msg)

    run = TuflowStringParser(source)
    aep = run.aep.numeric_value if run.aep is not None else None
    if aep is None or not isfinite(aep) or run.duration is None or run.tp is None:
        msg = "Require numeric AEP, duration and temporal pattern in the source filename."
        raise ValueError(msg)
    event = EventDefinition(
        name=run.raw_run_code,
        aep_percent=float(aep),
        discharge_m3s=peak,
        tailwater_elevation_m=tailwater,
        source=str(flow.source),
        notes=(
            f"{run.aep}, {run.duration}, {run.tp}. Earliest positive observed peak at "
            f"{flow.hours[sample]:g} model h. Flow at {FLOW_LOCATION} in m³/s. "
            f"Coincident Water Level at {TAILWATER_LOCATION} in metres AHD."
        ),
    )
    crossing = CrossingDefinition(
        name=FLOW_LOCATION,
        groups=(
            CulvertGroupDefinition(
                name="Pipes",
                quantity=3,
                barrel=CircularBarrelDefinition(
                    diameter_mm=1200,
                    length=40,
                    inlet_invert=10,
                    outlet_invert=9.5,
                    roughness=0.013,
                    material=CulvertMaterialName.CONCRETE_PIPE,
                ),
            ),
        ),
    )
    (scenario,) = materialize_event_scenarios((event,), crossing, default_tailwater=9.5)
    return solve_crossing_scenario(crossing, scenario)


def main() -> None:
    """Print the synthetic event boundary and the calculated headwater."""
    result = assess_crossing(SOURCE)
    hydraulics = result.hydraulic_result
    print(f"{result.scenario_name} | {result.aep_percent}% AEP | Q {hydraulics.total_discharge:g} m³/s")
    print(
        f"Tailwater {result.tailwater_override_elevation} m AHD | headwater {hydraulics.headwater_elevation:.3f} m AHD"
    )
    print(result.source)
    print(result.notes)


if __name__ == "__main__":
    main()
