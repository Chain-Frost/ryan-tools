"""Check documentation values against the existing numerical kernels, not vice versa."""

import pytest
from ryan_hydrology.functions.hydrology.arr1987 import equations as eq

from ryan_library.functions.hydrology.arr1987 import catalogue as a
from ryan_library.orchestrators.hydrology.regional_equation_notes import INDEX, RUNOFF


def test_all_arr_available_branches_documented() -> None:
    names = [
        f"ARR1987_{key}_{family}"
        for family, groups in (("IFM", INDEX), ("PRM", RUNOFF))
        for group in groups
        for key in group[0]
    ]
    assert len(set(names)) == len(names)
    assert set(names) == {method.identifier for method in a.METHODS.values() if method.source_available}


@pytest.mark.parametrize(("family", "groups"), [("IFM", INDEX), ("PRM", RUNOFF)])
def test_documented_constants_match_kernels(family: str, groups: tuple[object, ...]) -> None:
    # Typed groups are known immutable module tables. Select the appropriate
    # typed value instead of copying the evaluator's equations into the test.
    assert groups == (INDEX if family == "IFM" else RUNOFF)
    for keys, _, constants, symbols, ref, nodes, driver, _ in INDEX if family == "IFM" else RUNOFF:
        for key in keys:
            method = f"ARR1987_{key}_{family}"
            for node, factors in nodes:
                d = {
                    "area_km2": 85.0,
                    "mainstream_length_km": 15.0,
                    "mar_mm": 400.0,
                    "clearing_percent": 60.0,
                    "length_times_eas_m": 44.0,
                }
                if driver:
                    d[
                        {"A (km²)": "area_km2", "L (km)": "mainstream_length_km", "D (%)": "clearing_percent"}[driver]
                    ] = node
                c = dict(zip(symbols, constants, strict=True))
                expected = (
                    c["k"]
                    * d["area_km2"] ** c.get("a", 0.0)
                    * d["mar_mm"] ** c.get("b", 0.0)
                    * d["length_times_eas_m"] ** c.get("h", 0.0)
                    * d["mainstream_length_km"] ** c.get("l", 0.0)
                    * 10 ** (c.get("d", 0.0) * d["clearing_percent"])
                )
                for j, ari in enumerate(a.ARIS):
                    if family == "IFM":
                        anchor, actual, factor = eq._index_factors(method, d, ari)  # pyright: ignore[reportPrivateUsage]
                    else:
                        anchor, actual, factor = eq._runoff(method, d, j)  # pyright: ignore[reportPrivateUsage]
                    assert anchor == ref
                    assert actual == pytest.approx(expected, rel=1e-12)
                    assert factor.value == pytest.approx(factors[j], rel=1e-12)
