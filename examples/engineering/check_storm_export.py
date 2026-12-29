"""Check a PMP Toolkit gross storm against the PyRORB direct-depth STM reader.

Install the verified PMP Toolkit wheel with its models extra. This synthetic
historical depth tests the model interface only. No losses, spatial adjustment
or probability are inferred. A real PMP calculation requires approved data.
"""

from decimal import Decimal
from importlib import import_module

from pyrorb.rorb_codec import parse_direct_design_stm


def check_export() -> None:
    """Preserve 5 mm over 15 minutes on 1 km², including the dry middle interval."""
    # PMP Toolkit is a separately distributed application.
    models = import_module("pmp_toolkit.rainfall.model_exports")
    area = models.SubareaRainfall("A", 1.0, 5.0, (2.0, 0.0, 3.0))
    storm = models.GrossStorm("demo", "historical", "synthetic control", (0, 300, 600, 900), (area,))
    exported = models.render_rorb_stm(storm, ("A",), 200, title="Gross storm check")
    model = parse_direct_design_stm(exported.payload).model
    if (
        model.finish_increment != 3
        or model.calculation_increments != 200
        or model.interval_depths_mm != (Decimal(2), Decimal(0), Decimal(3))
    ):
        msg = "Export changed the direct rainfall depths or calculation window."
        raise ValueError(msg)
    print("5 mm over 1 km² = 5,000 m³ gross rainfall. Three intervals preserved.")


if __name__ == "__main__":
    check_export()
