"""Exercise specialist loss grouping with Ryan Tools rainfall audit records."""

from dataclasses import replace

import pytest

from ryan_library.functions.tuflow.loss_combinations import (
    CellAssignment,
    UnresolvedLossCombinationError,
    group_observed_pairs,
    observed_pairs_from_assignments,
)
from ryan_library.orchestrators.tuflow.rainfall_input_audit import MaterialDefinition, SoilDefinition


def test_audit_records_resolve_only_within_the_rainfall_footprint() -> None:
    inventory = observed_pairs_from_assignments(
        [1, 2, 3],
        [CellAssignment(7, "root.tgc:1"), CellAssignment(8, "nested.tgc:2", (3,))],
        [CellAssignment(10, "soil.tgc:1")],
        rainfall_cells={1, 2},
    )
    material = MaterialDefinition(7, 0.0, 0.0, 0.25, "defined")
    materials = {7: material, 8: MaterialDefinition(8, None, None, None, "unresolved")}
    soils = {10: SoilDefinition(10, "ILCL", (("IL", "12"), ("CL", "2")), "defined")}

    (group,) = group_observed_pairs(inventory.observed_pairs, materials, soils)
    assert group.category == "coupled"
    assert group.material_ids == (7,)
    assert group.soil_ids == (10,)
    assert group.cell_count == 2

    materials[7] = replace(material, status="unresolved")
    with pytest.raises(UnresolvedLossCombinationError, match="Material 7 is not resolved"):
        group_observed_pairs(inventory.observed_pairs, materials, soils)
