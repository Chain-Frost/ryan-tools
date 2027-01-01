"""Check a PMP Toolkit gross storm against the PyRORB direct-depth STM reader.

Install the verified PMP Toolkit wheel with its models extra. This synthetic
historical depth tests the model interface only. No losses, spatial adjustment
or probability are inferred. A real PMP calculation requires approved data.
"""

from decimal import Decimal
from importlib import import_module

from pyrorb.rorb_codec import parse_direct_design_stm


def check_export() -> None:
    """Replay two event windows and verify every gross interval, including the dry gap."""
    models = import_module("pmp_toolkit.rainfall.model_exports")
    # Independent volume controls in m³ per five minutes, including the dry gap.
    # One millimetre covers 1,000 or 2,400 m³ for these two contributing areas.
    for area_km2, depths, interval_volumes_m3 in (
        (1.0, (2.0, 0.0, 3.0), (2000, 0, 3000)),
        (2.4, (4.25, 0.0, 5.0, 3.25), (10200, 0, 12000, 7800)),
    ):
        area = models.SubareaRainfall("A", area_km2, sum(depths), depths)
        times = tuple(300 * index for index in range(len(depths) + 1))
        storm = models.GrossStorm("demo", "historical", "synthetic control", times, (area,))
        exported = models.render_rorb_stm(storm, ("A",), 200, title="Gross storm check")
        model = parse_direct_design_stm(exported.payload).model
        parsed = model.interval_depths_mm
        # Bound accumulated clock drift over the entire 200-step run to one microsecond.
        elapsed_s = model.timestep_hours * 3600 * model.calculation_increments
        parsed_volumes = tuple(depth * Decimal(str(area_km2)) * 1000 for depth in parsed)
        if (
            model.start_increment != 0
            or model.finish_increment != len(depths)
            or model.calculation_increments != 200
            or parsed != tuple(Decimal(str(value)) for value in depths)
            or parsed_volumes != interval_volumes_m3
            or abs(elapsed_s - 60_000) > Decimal("0.000001")
        ):
            msg = "Export changed the direct rainfall depths, gross volume or calculation window."
            raise ValueError(msg)
        print(
            f"{sum(depths):g} mm over {area_km2:g} km² = {sum(parsed_volumes):,.0f} m³ gross rainfall. {len(depths)} intervals preserved."
        )


if __name__ == "__main__":
    check_export()
