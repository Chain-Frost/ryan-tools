"""Tables and Excel output for named peak selections on one TUFLOW dataset."""

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from ...classes.column_definitions import DEFAULT_BASE_DEFINITIONS, ColumnDefinition, ColumnMetadataRegistry
from ..ensemble_settings import Policy
from ..excel_export import ExcelExporter, WorkbookOptions


@dataclass(frozen=True, slots=True)
class PeakSelectionResult:
    """Policy and per-duration and critical-duration rows for one named selection."""

    policy: Policy
    durations: pd.DataFrame
    critical: pd.DataFrame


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


def write_peak_comparison(
    output_path: Path,
    results: Mapping[str, PeakSelectionResult],
    *,
    population: str,
    raw: pd.DataFrame | None = None,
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
    if raw is not None:
        tables["raw-peaks"] = raw
    definitions = {
        **DEFAULT_BASE_DEFINITIONS,
        "selection_name": ColumnDefinition("selection_name", "Name linking the result to the selections worksheet."),
        "statistic": ColumnDefinition("statistic", "Calculated across eligible observations for each duration."),
        "representative": ColumnDefinition("representative", "Rule used to select an actual temporal pattern."),
        "critical_ranking": ColumnDefinition("critical_ranking", "Quantity used to choose the critical duration."),
    }
    ExcelExporter().export_dataframes(
        {output_path.stem: {"sheets": list(tables), "dataframes": list(tables.values())}},
        output_directory=output_path.parent,
        file_name=output_path.name,
        include_data_dictionary=True,
        data_dictionary_metadata={
            "Population": population,
            "Critical duration": "Find the maximum ranking value independently within each selection. "
            "Equal maxima retain the first duration summary row.",
            "Unavailable results": "Unusable duration groups have no ranking value. "
            "'none' as representative leaves adopted fields blank.",
        },
        workbook_options=WorkbookOptions(registry=ColumnMetadataRegistry(base_definitions=definitions)),
    )
