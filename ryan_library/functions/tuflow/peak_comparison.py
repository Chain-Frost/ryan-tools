"""Tables and Excel output for named peak selections on one TUFLOW dataset."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from itertools import chain
from math import isclose, isinf, isnan
from numbers import Integral, Real
from pathlib import Path

import pandas as pd

from ...classes.column_definitions import DEFAULT_BASE_DEFINITIONS, ColumnDefinition, ColumnMetadataRegistry
from ..ensemble_settings import Policy
from ..excel_export import DATA_DICTIONARY_SHEET_NAME, ExcelExporter, WorkbookOptions, build_data_dictionary
from ..versioning import get_tools_version
from ..workbook_verification import read_saved_workbook, verify_saved_rows


@dataclass(frozen=True, slots=True)
class PeakSelectionResult:
    """Policy and per-duration and critical-duration rows for one named selection."""

    policy: Policy
    durations: pd.DataFrame
    critical: pd.DataFrame


def _same_peak_cell(actual: object, expected: object) -> bool:
    if isinstance(expected, str):
        if not expected:
            return actual is None
        return isinstance(actual, str) and actual == expected
    if expected is None or expected is pd.NA or expected is pd.NaT:
        return actual is None
    if pd.api.types.is_bool(expected):
        return actual is bool(expected)
    if isinstance(expected, Integral):
        return isinstance(actual, (int, float)) and not isinstance(actual, bool) and actual == int(expected)
    if isinstance(expected, Real):
        value = float(expected)
        if isnan(value):
            return actual is None
        if isinf(value):
            return actual == str(value)  # pandas writes nonfinite infinities as text in Excel.
        return (
            isinstance(actual, (int, float)) and not isinstance(actual, bool) and isclose(actual, value, rel_tol=1e-14)
        )
    return True  # The peak tables' identifier, count and measure fields are scalar text or numeric.


def peak_workbook_options(
    summaries: Mapping[str, pd.DataFrame],
    *,
    registry: ColumnMetadataRegistry | None = None,
    allow_oversize_fallback: bool = False,
) -> WorkbookOptions:
    """Keep identifiers literal and verify the staged summary sheets before publishing."""

    def verify(path: Path) -> None:
        with read_saved_workbook(path) as book:
            for name, frame in summaries.items():
                if name not in book.sheetnames:
                    msg = f"Staged peak workbook is missing worksheet {name!r}."
                    raise ValueError(msg)
                if not len(frame.columns):
                    continue
                sheet = book[name]
                if sheet.max_row != len(frame) + 1 or sheet.max_column != len(frame.columns):
                    msg = f"Staged peak workbook dimensions differ from the source in {name!r}."
                    raise ValueError(msg)
                records = chain([tuple(frame.columns)], frame.itertuples(index=False, name=None))
                verify_saved_rows(
                    sheet.iter_rows(),
                    records,
                    matches=_same_peak_cell,
                    mismatch=f"Staged peak workbook differs from the source in {name!r}",
                )

    return WorkbookOptions(registry=registry, verify=verify, allow_oversize_fallback=allow_oversize_fallback)


def validate_selections(selections: Mapping[str, object]) -> None:
    """Require at least one policy and distinct, non-empty selection names."""
    if not selections:
        msg = "Supply at least one named peak selection."
        raise ValueError(msg)
    names: set[str] = set()
    for name, selection in selections.items():
        key = name.strip().casefold()
        if not key or key in names or name != name.strip():
            msg = f"Expected a distinct, non-empty selection name without surrounding whitespace. Received {name!r}."
            raise ValueError(msg)
        if not isinstance(selection, Policy):
            msg = f"Peak selection {name!r} requires a Policy."
            raise ValueError(msg)
        names.add(key)


def coverage_metadata(first: pd.DataFrame, *others: pd.DataFrame) -> dict[str, str]:
    """Return the coverage assumptions shared by all reported selections."""
    settings = dict(first.attrs.get("coverage_settings", {}))
    if any(frame.attrs.get("coverage_settings", {}) != settings for frame in others):
        msg = "Peak comparison selections have inconsistent coverage settings."
        raise ValueError(msg)
    return settings


def write_peak_workbook(
    output_path: Path,
    summaries: Mapping[str, pd.DataFrame],
    *,
    raw_tables: Mapping[str, pd.DataFrame] | None = None,
    metadata: Mapping[str, str],
    registry: ColumnMetadataRegistry,
    allow_oversize_fallback: bool = False,
) -> None:
    """Publish literal peak tables and their dictionary, verifying the summary sheets.

    The dictionary is a table in the same batch so the legacy oversized-report
    fallback publishes it alongside the data in CSV and Parquet.
    """
    tables = {**summaries, **(raw_tables or {})}
    if len(tables) != len(summaries) + len(raw_tables or {}) or DATA_DICTIONARY_SHEET_NAME in tables:
        msg = "Peak report worksheet names must be distinct and cannot use 'data-dictionary'."
        raise ValueError(msg)
    tables[DATA_DICTIONARY_SHEET_NAME] = build_data_dictionary(
        sheet_frames=tables,
        metadata_rows=metadata,
        registry=registry,
    )
    ExcelExporter().export_dataframes(
        {output_path.stem: {"sheets": list(tables), "dataframes": list(tables.values())}},
        output_directory=output_path.parent,
        file_name=output_path.name,
        workbook_options=peak_workbook_options(summaries, allow_oversize_fallback=allow_oversize_fallback),
    )


def write_peak_comparison(
    output_path: Path,
    results: Mapping[str, PeakSelectionResult],
    *,
    population: str,
    raw: pd.DataFrame | None = None,
    metadata: Mapping[str, str] | None = None,
    column_definitions: Mapping[str, ColumnDefinition] | None = None,
) -> None:
    """Write the comparison to a new Excel workbook with a policy key and optional raw data."""
    if not results or output_path.suffix.lower() != ".xlsx":
        msg = "Supply peak comparison results and a new XLSX path."
        raise ValueError(msg)
    # Keep Excel cell values stable across policies with different populated columns.
    tables = {
        "selections": pd.DataFrame(
            [
                {
                    "selection_name": name,
                    "statistic": result.policy.statistic.value,
                    "representative": result.policy.representative.value,
                    "critical_ranking": result.policy.critical_ranking.value,
                }
                for name, result in results.items()
            ]
        ),
        "aep-duration": pd.concat(
            [result.durations.astype(object).assign(selection_name=name) for name, result in results.items()],
            ignore_index=True,
        ),
        "critical-duration": pd.concat(
            [result.critical.astype(object).assign(selection_name=name) for name, result in results.items()],
            ignore_index=True,
        ),
    }
    for frame in tables.values():
        names = frame.pop("selection_name")
        frame.insert(0, "selection_name", names)
    definitions = {
        **DEFAULT_BASE_DEFINITIONS,
        **(column_definitions or {}),
        "selection_name": ColumnDefinition("selection_name", "Name linking the result to the selections worksheet."),
        "statistic": ColumnDefinition("statistic", "Calculated across eligible observations for each duration."),
        "representative": ColumnDefinition("representative", "Rule used to select an actual temporal pattern."),
        "critical_ranking": ColumnDefinition("critical_ranking", "Quantity used to choose the critical duration."),
    }
    write_peak_workbook(
        output_path,
        tables,
        raw_tables={"raw-peaks": raw} if raw is not None else None,
        metadata={
            "Generated at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "Generator": f"ryan-tools {get_tools_version()}",
            **coverage_metadata(*(result.critical for result in results.values())),
            "Population": population,
            "Critical duration": "Find the maximum ranking value independently within each selection. "
            "Equal maxima retain the first duration summary row.",
            "Unavailable results": "Unusable duration groups have no ranking value. "
            "'none' as representative leaves adopted fields blank.",
            **(metadata or {}),
        },
        registry=ColumnMetadataRegistry(base_definitions=definitions),
    )
