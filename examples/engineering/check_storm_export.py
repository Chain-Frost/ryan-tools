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
    for area_km2, depths, volume_m3 in (
        (1.0, (2.0, 0.0, 3.0), 5000),
        (2.4, (4.25, 0.0, 5.0, 3.25), 30000),
    ):
        area = models.SubareaRainfall("A", area_km2, sum(depths), depths)
        times = tuple(300 * index for index in range(len(depths) + 1))
        storm = models.GrossStorm("demo", "historical", "synthetic control", times, (area,))
        exported = models.render_rorb_stm(storm, ("A",), 200, title="Gross storm check")
        model = parse_direct_design_stm(exported.payload).model
        parsed = model.interval_depths_mm
        if (
            model.finish_increment != len(depths)
            or model.calculation_increments != 200
            or parsed != tuple(Decimal(str(value)) for value in depths)
            or sum(parsed) * Decimal(str(area_km2)) * 1000 != volume_m3
        ):
            msg = "Export changed the direct rainfall depths, gross volume or calculation window."
            raise ValueError(msg)
        print(
            f"{sum(depths):g} mm over {area_km2:g} km² = {volume_m3:,} m³ gross rainfall. {len(depths)} intervals preserved."
        )


if __name__ == "__main__":
    check_export()
