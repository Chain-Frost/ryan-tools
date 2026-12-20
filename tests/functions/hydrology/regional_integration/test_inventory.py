"""Coverage of the held-method inventory and historical rainfall distinction."""

from ryan_library.functions.hydrology.arr1987.catalogue import METHODS
from ryan_library.functions.hydrology.regional_integration.inventory import method_inventory


def test_complete_inventory_does_not_enable_held_methods() -> None:
    records = method_inventory(("pilbara", "rffe", "goldfields", "arr1987", "kimberley", "wheatbelt"))
    indexed = {row["method"]: row for row in records}
    assert len(indexed) == len(records) == 37
    for key, method in METHODS.items():
        row = indexed[key]
        assert row["status"] == ("HELD" if method.source_available else "UNSUPPORTED")
        if method.family == "PRM":
            assert "no BoM2016 substitution" in row["rainfall_basis"]
    assert indexed["GF-L12-S"]["status"] == "HELD"
    assert indexed["GF-L12-N"]["status"] == "HELD"
    assert indexed["ARR_RFFE"]["status"] == "REVIEW_IMPORT"
