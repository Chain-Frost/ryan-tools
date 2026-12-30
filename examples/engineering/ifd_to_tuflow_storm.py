"""Build a candidate TUFLOW rainfall boundary from synthetic BoM-format IFD.

The 1% AEP column represents point intensities of 48, 36 and 24 mm/h.
Their 15, 30 and 60 minute depths are 12, 18 and 24 mm. The synthetic
1 km² catchment uses unity areal reduction, no preburst and explicit zero
losses. The method uses nested front-loading. PyTUFLOW resolves the exported
event and reads the actual rainfall CSV.
"""

from importlib import import_module
from math import fsum
from pathlib import Path
from tempfile import TemporaryDirectory

from ryan_hydrology.functions.hydrology.nested_storm_sources import curve_from_bom_file
from ryan_hydrology.functions.hydrology.nested_storm_tuflow import write_tuflow_bundle
from ryan_hydrology.functions.hydrology.nested_storms import EventLosses, generate_storm
from ryan_hydrology.functions.hydrology.rainfall_loss_screening import LossSpec

SOURCE = Path(__file__).with_name("synthetic_ifd.csv")
AEP = "1% AEP"
EVENT = "AEP1_60_FL"
BOUNDARY = "RF"


def export_storm(source: Path, folder: Path) -> Path:
    """Read BoM-format intensities and generate one gross rainfall event in a new folder."""
    curve = curve_from_bom_file(source, AEP, area_km2=1)
    storm = generate_storm(
        curve, 60, timestep_min=15, loading="FL", losses=EventLosses(LossSpec(0, continuing_loss_mm_per_hour=0))
    )
    write_tuflow_bundle(folder, {EVENT: storm}, boundary_name=BOUNDARY, kind="gross")
    control = folder / "synthetic.tcf"
    # The public reader and the repository build both load this TEF spelling (see #598).
    with control.open("x", encoding="utf-8") as stream:
        stream.write("Event File == Event_File.tef\nBC Database == bc_dbase.csv\n")
    return control


def read_rainfall(control: Path) -> tuple[tuple[float, ...], tuple[float, ...]]:
    """Read model hours and gross incremental depths in mm through PyTUFLOW."""
    pytuflow = import_module("pytuflow")
    model = pytuflow.TCF(control)
    frame = model.context({"e1": EVENT}).bc_dbase().value(BOUNDARY)
    return tuple(float(hour) for hour in frame.index), tuple(float(depth) for depth in frame["Rainfall"])


def main() -> None:
    """Check depth and timing after resolving the event through the candidate TCF."""
    with TemporaryDirectory(prefix="synthetic-ifd-") as directory:
        control = export_storm(SOURCE, Path(directory) / "bundle")
        hours, depths = read_rainfall(control)
        if hours != (0.0, 0.25, 0.5, 0.75, 1.0, 1.25) or depths != (0, 12, 6, 3, 3, 0):
            msg = f"Unexpected boundary clock or depths: {hours}, {depths}"
            raise AssertionError(msg)
        print(f"{AEP} | 60 min | {fsum(depths):g} mm gross rainfall | 24,000 m³ on 1 km²")


if __name__ == "__main__":
    main()
