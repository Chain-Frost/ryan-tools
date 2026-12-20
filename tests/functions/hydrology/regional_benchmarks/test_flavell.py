"""Fixed Flavell (2012) arithmetic, no project entry point or event conversion."""

from dataclasses import replace
from math import sqrt

import pytest

from ryan_library.functions.hydrology import kimberley_screening as k
from ryan_library.functions.hydrology import wheatbelt_screening as w
from ryan_library.functions.hydrology.flavell import kimberley, leinster, wheatbelt

from .test_inputs import NO_SLOPE, SITE

# Published equation order. Independent targets from issue #8 S1-S3, #25 and #26 S1-S4.
ARIS = (2, 5, 10, 20, 50, 100)


@pytest.mark.parametrize(
    ("ari", "expected"),
    [
        (2, (0.4446660434, 0.4436066902, 0.6399266416, 0.6708542772, 0.4112633252, 0.38)),
        (5, (1.4128749366, 1.0414310988, 2.0659288388, 1.6048167454, 1.2625286361, 0.86)),
        (10, (2.5900252032, 2.5740800621, 3.7778397116, 3.9568068977, 2.3409385128, 2.15)),
        (20, (4.3426640738, 4.3044443396, 6.3848908759, 6.6791669859, 3.8580513367, 3.53)),
        (50, (6.7043288683, 6.7174451479, 9.6245278825, 10.2040466371, 6.2717657100, 5.78)),
        (100, (9.2749927140, 9.3155783514, 13.4213254773, 14.2843515047, 8.5285233672, 7.87)),
    ],
)
def test_leinster(ari: int, expected: tuple[float, ...]) -> None:
    # Eqs 32-37 and 38-43. S2 and S3 exercise the shape rule outside calibration.
    assert leinster(SITE, "GF-L12-S", ari).flow_m3s == pytest.approx(expected[0], abs=5.01e-11)
    assert leinster(NO_SLOPE, "GF-L12-N", ari).flow_m3s == pytest.approx(expected[1], abs=5.01e-11)
    j = ARIS.index(ari)
    flows: list[float] = []
    for area, length, slope in ((2, 2.5, 8), (4, 1, 6), (1, 1, 10)):
        shape = length**2 / area
        h = max(shape, 1 / shape)
        x = area * sqrt(slope)
        flows.append(
            (0.16, 0.48, 0.89, 1.45, 2.44, 3.28)[j]
            * x ** (0.82, 0.84, 0.84, 0.85, 0.82, 0.83)[j]
            * h ** (-0.35, -0.33, -0.34, -0.33, -0.36, -0.35)[j]
        )
        flows.append(
            (0.38, 0.86, 2.15, 3.53, 5.78, 7.87)[j]
            * area ** (0.70, 0.72, 0.72, 0.73, 0.71, 0.72)[j]
            * h ** (-0.29, -0.27, -0.28, -0.27, -0.30, -0.29)[j]
        )
    assert flows == pytest.approx(expected, abs=5.01e-11)


@pytest.mark.parametrize(
    ("ari", "depth", "area_target", "slope_target", "maximum"),
    [
        (2, 120, 841.380721776, 759.360642214, 841.380721776),
        (5, 160, 1282.850995922, 1252.287864679, 1282.850995922),
        (10, 190, 1749.705039445, 1809.387768958, 1809.387768958),
        (20, 230, 2284.777808542, 2395.402105555, 2395.402105555),
        (50, 290, 3549.872687299, 3427.850664211, 3549.872687299),
        (100, 350, 4737.401901338, 4790.107661403, 4790.107661403),
    ],
)
def test_kimberley(ari: int, depth: float, area_target: float, slope_target: float, maximum: float) -> None:
    rain = k.Rainfall(
        k.Quantity(depth, "mm"),
        "ARR1987",
        1440,
        ari,
        "ARI_year",
        "centroid_point",
        "baseline",
        -16,
        127,
        "GDA94",
        "a" * 64,
        "review",
        "b" * 64,
        k.RAIN_INPUT_CHECKS,
    )
    review = k.Review(
        "S",
        {
            "area_km2": k.Quantity(1000, "km²"),
            "mainstream_length_km": k.Quantity(60, "km"),
            "eas_m_per_km": k.Quantity(4, "m/km"),
            "latitude_deg": k.Quantity(-16, "degree"),
            "longitude_deg": k.Quantity(127, "degree"),
        },
        "geometry",
        "equal_area_mainstream",
        "GDA94",
        "central_kimberley",
        "region",
        "rugged_inland",
        "physical",
        rain,
    )
    qa = kimberley(review, k.AREA, ari)
    dry = replace(review, rainfall=None)
    qs = kimberley(dry if ari < 10 else review, k.SLOPE, ari)
    mx = kimberley(review, k.MAXIMUM, ari)
    assert (qa.flow_m3s, qs.flow_m3s, mx.flow_m3s) == pytest.approx((area_target, slope_target, maximum), abs=5.1e-10)
    assert dict(mx.inputs)["area_flow_m3s"] == qa.flow_m3s
    assert dict(mx.inputs)["slope_flow_m3s"] == qs.flow_m3s
    assert mx.status == "COMPARISON_ONLY"
    for bad in (
        dry,
        replace(review, physical_class="flat"),
        replace(review, geometry_held=True),
        replace(review, rainfall=replace(rain, edition="BoM2016")),
        replace(review, rainfall=replace(rain, ari_years=200)),
    ):
        with pytest.raises(ValueError):
            kimberley(bad, k.MAXIMUM, ari)
    if ari >= 10:
        with pytest.raises(ValueError):
            kimberley(dry, k.SLOPE, ari)


@pytest.mark.parametrize(
    ("area", "length", "depths", "direct", "growth"),
    [
        (
            1,
            2,
            (35, 45, 53, 63),
            (0.322834437, 0.667890150, 0.873239272, 1.386499811),
            (2.648214639, 4.478394389, 2.648214639, 4.478394389),
        ),
        (
            100,
            15,
            (40, 50, 60, 70),
            (8.290298950, 14.625304806, 31.092997603, 48.548775228),
            (79.619991374, 121.371938069, 79.619991374, 121.371938069),
        ),
        (
            sqrt(100 * 1000),
            30,
            (40, 50, 60, 70),
            (17.929583107, 30.556592743, 60.072236005, 89.954870567),
            (141.229146790, 208.245525363, 141.088701523, 207.579513160),
        ),
        (
            6840,
            150,
            (40, 50, 60, 70),
            (140.623460109, 218.544977944, 439.518449843, 611.781248202),
            (846.149839311, 1119.180259548, 845.578282514, 1116.431193344),
        ),
    ],
)
def test_wheatbelt(
    area: float, length: float, depths: tuple[float, ...], direct: tuple[float, ...], growth: tuple[float, ...]
) -> None:
    # Eqs 26-31. Only Q20 rainfall is used for the tail. No choice of interpolation is endorsed.
    def fixture(ari: int, depth: float) -> w.Review:
        rain = w.Rainfall(
            w.Quantity(depth, "mm"),
            "ARR1987",
            720,
            ari,
            "ARI_year",
            "centroid_point",
            "baseline",
            -32,
            117,
            "EPSG:4283",
            "grid",
            "a" * 64,
            "review",
            w.RAIN_INPUT_CHECKS,
            "v1",
            -32,
            117,
            "EPSG:4283",
            "b" * 64,
        )
        geometry = {
            "area_km2": w.Quantity(area, "km²"),
            "mainstream_length_km": w.Quantity(length, "km"),
            "eas_m_per_km": w.Quantity(0.85 if area == 6840 else 4, "m/km"),
            "latitude_deg": w.Quantity(-32, "degree"),
            "longitude_deg": w.Quantity(117, "degree"),
        }
        return w.Review(
            "S",
            geometry,
            "geometry",
            "equal_area_mainstream",
            "EPSG:4283",
            "reviewed_wheatbelt",
            "reviewed_loam",
            (w.Quantity(80, "%"), w.Quantity(20, "%"), w.Quantity(0, "%")),
            "reviewed_comparable",
            "reviewed_representative",
            "physical",
            (
                rain,
                replace(rain, ari_years=50, depth=w.Quantity(80, "mm")),
                replace(rain, ari_years=50, duration_min=1440, depth=w.Quantity(100, "mm")),
            ),
        )

    for ari, depth, target in zip(ARIS[:4], depths, direct, strict=True):
        assert wheatbelt(fixture(ari, depth), ari).flow_m3s == pytest.approx(target, abs=5.1e-10)
    review = fixture(20, depths[-1])
    semi = tuple(wheatbelt(review, y, growth="semi-log").flow_m3s for y in (50, 100))
    both = tuple(wheatbelt(review, y, growth="log-log").flow_m3s for y in (50, 100))
    assert (*semi, *both) == pytest.approx(growth, abs=5.1e-10)
    if area not in (1, 100):
        with pytest.raises(ValueError, match="Specify"):
            wheatbelt(review, 50)
    else:
        assert wheatbelt(review, 50).flow_m3s == semi[0]
    with pytest.raises(ValueError):
        wheatbelt(replace(review, storage="incompatible"), 20)
    with pytest.raises(ValueError):
        wheatbelt(fixture(50, 70), 100)
