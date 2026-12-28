"""Explicit homogeneous units in column metadata; no inferred units."""

from typing import cast

import pytest

from ryan_library.classes.column_definitions import ColumnDefinition, ColumnMetadataRegistry


def test_unit_is_optional_and_explicit() -> None:
    assert ColumnDefinition("Q", "Discharge", "float").unit is None
    assert ColumnDefinition("Q", "Discharge", "float", unit="m³/s").unit == "m³/s"
    assert ColumnMetadataRegistry.default().definition_for("Q").unit is None


@pytest.mark.parametrize("invalid", ["", " ", " m", "m ", "m\n/s", 12])
def test_invalid_display_unit(invalid: object) -> None:
    with pytest.raises(ValueError, match="Column unit"):
        ColumnDefinition("Q", "Discharge", unit=cast("str", invalid))


def test_unit_is_not_inherited_from_sheet_override_or_generated_prefix() -> None:
    registry = ColumnMetadataRegistry(
        base_definitions={"Q": ColumnDefinition("Q", "Discharge", "float", unit="m³/s")},
        sheet_specific={
            "Rates": {"Q": ColumnDefinition("Q", "Discharge", "float", unit="L/s")},
            "Unknown": {"Q": ColumnDefinition("Q", "Discharge", "float")},
        },
    )
    assert registry.definition_for("Q", "Rates").unit == "L/s"
    assert registry.definition_for("Q", "Unknown").unit is None
    assert registry.definition_for("Q", "Other").unit == "m³/s"
    assert registry.definition_for("Q_m3s").unit is None
    assert all(row.unit is None for row in registry.iter_definitions(["Unknown", "Mean_Q", "Median_Q"]))
