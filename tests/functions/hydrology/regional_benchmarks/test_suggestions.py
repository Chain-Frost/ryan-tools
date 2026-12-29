"""Check method suggestions for a catchment loaded by the consumer workflow."""

from pathlib import Path

from ryan_library.functions.hydrology.regional_methods import Inputs, Region, compare_methods
from ryan_library.orchestrators.hydrology.regional_flow_workflow import read_catchments

# Shared by test_batch.py and test_reference.py.
REGIONS = (Region("pilbara", "map", True), Region("wheatbelt", "map", False, 5), Region("kimberley", "map", False, 10))
KEY = "ARR1987_PILBARA_IFM"
OTHER = "ARR1987_WB_LOAM_LATERITE_IFM"


def test_existing_pilbara() -> None:
    source = Path(__file__).parents[3] / "fixtures" / "regional-flow" / "synthetic_catchments.csv"
    c = next(x for x in read_catchments(source) if x.identifier == "NODE")
    rows = compare_methods(
        Inputs("NODE", pilbara_site=c), [Region("flavell_pilbara", "review", True)], 20, nearby_km=0, mode="both"
    )
    assert len(rows) == 2
    assert all(r.result and r.result.flow_m3s > 0 for r in rows)
