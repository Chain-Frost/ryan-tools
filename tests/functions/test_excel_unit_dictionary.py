"""Unit metadata on selected dictionary rows and saved workbooks."""

from pathlib import Path

import pandas as pd
from openpyxl import load_workbook

from ryan_library.classes.column_definitions import ColumnDefinition, ColumnMetadataRegistry
from ryan_library.functions.excel_export import ExcelExporter, WorkbookOptions, build_data_dictionary


def _registry() -> ColumnMetadataRegistry:
    return ColumnMetadataRegistry(
        base_definitions={
            "Q": ColumnDefinition("Q", "Discharge", "float", unit="m³/s"),
            "Value": ColumnDefinition("Value", "Mixed measures", "float"),
        },
        sheet_specific={"Rates": {"Q": ColumnDefinition("Q", "Flow", "float", unit="L/s")}},
    )


def test_default_and_unselected_units_do_not_add_column() -> None:
    frame = pd.DataFrame({"Value": [1.0]})
    expected = ["sheet", "column", "description", "value_type", "pandas_dtype"]
    assert list(build_data_dictionary(sheet_frames={"Results": frame}).columns) == expected
    assert list(build_data_dictionary(sheet_frames={"Results": frame}, registry=_registry()).columns) == expected


def test_selected_units_and_missing_metadata_are_explicit() -> None:
    frame = pd.DataFrame({"Q": [1.0], "Value": [2.0]})
    result = build_data_dictionary(
        sheet_frames={"Results": frame, "Rates": frame, "Empty": pd.DataFrame()},
        metadata_rows={"source": "synthetic"},
        registry=_registry(),
    )
    assert result["unit"].tolist() == ["", "m³/s", "", "L/s", "", ""]
    assert result["column"].tolist() == ["source", "Q", "Value", "Q", "Value", "<no columns>"]


def test_saved_workbook_carries_declared_units_without_changing_values(tmp_path: Path) -> None:
    frame = pd.DataFrame({"Q": [1.25], "Value": [2.5]})
    ExcelExporter().save_to_excel(
        frame,
        sheet_name="Rates",
        file_name="units.xlsx",
        output_directory=tmp_path,
        include_data_dictionary=True,
        workbook_options=WorkbookOptions(registry=_registry()),
    )
    book = load_workbook(tmp_path / "units.xlsx", data_only=False)
    try:
        assert list(book["Rates"].values) == [("Q", "Value"), (1.25, 2.5)]
        rows = list(book["data-dictionary"].values)
        assert rows[0] == ("sheet", "column", "description", "value_type", "pandas_dtype", "unit")
        assert [row[-1] for row in rows if row[0] == "Rates"] == ["L/s", None]
    finally:
        book.close()
