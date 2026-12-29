"""Read individual report sheets while sharing one open workbook."""

import pandas as pd


def read_sheet(workbook: pd.ExcelFile, sheet_name: str) -> pd.DataFrame:
    """Select a single DataFrame from pandas' overloaded workbook reader."""
    return pd.read_excel(workbook, sheet_name=sheet_name)  # pyright: ignore[reportUnknownMemberType]
