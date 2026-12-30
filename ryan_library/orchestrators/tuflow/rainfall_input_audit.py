"""Read-only inventory of selected TUFLOW rainfall and material/soil inputs.

TUFLOW control parsing, event resolution, and GIS/source reading use PyTUFLOW.
BC arithmetic normally uses its run-state reader, with a narrowly scoped floating-
point fallback for the pinned reader. Defined database rows are never presented as verified
active cell assignments; no routing, loss simulation, or TUFLOW launch occurs.
"""

from __future__ import annotations

import csv
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import asdict, dataclass
from importlib import import_module
from itertools import pairwise
from math import fsum, isfinite
from numbers import Integral
from pathlib import Path
from typing import Any, Protocol, cast

from ...functions.tuflow.command_plan import CommandPlan
from ...functions.tuflow.soil_loss_validation import validated_soil_parameters
from .rainfall_generation_evidence import RainfallGeneration, associate_generation
from .rainfall_regions import RegionLayer


@dataclass(frozen=True, slots=True)
class Finding:
    run_index: int
    code: str
    detail: str


@dataclass(frozen=True, slots=True)
class RainfallBoundary:
    name: str
    source: str
    column: str
    database_multiplier: str
    database_addition: str
    gis_f1: str | None
    gis_f2: str | None
    bc_adjusted_sum_mm: float | None
    spatially_adjusted_sum_mm: float | None
    status: str
    gis_sources: tuple[str, ...] = ()
    bc_database: str | None = None
    time_column: str = ""
    database_time_addition: str = "0"
    bc_adjusted_series: tuple[tuple[float, float], ...] = ()
    resolved_sources: tuple[str, ...] = ()
    boundary_kind: str = "gis-polygon"
    global_boundary_factor: float | None = None
    boundary_factored_sum_mm: float | None = None


@dataclass(frozen=True, slots=True)
class MaterialDefinition:
    material_id: int
    initial_loss_mm: float | None
    continuing_loss_mm_h: float | None
    fraction_impervious: float | None
    status: str


@dataclass(frozen=True, slots=True)
class SoilDefinition:
    soil_id: int
    method: str
    parameters: tuple[tuple[str, str], ...]
    status: str


@dataclass(frozen=True, slots=True)
class SelectedFile:
    path: str
    layer: str | None = None


@dataclass(frozen=True, slots=True)
class SelectedInput:
    """Ordered run-context input evidence, not proof of spatial application."""

    command: str
    value: str
    control_file: str | None
    line_number: int | None
    files: tuple[SelectedFile, ...]


@dataclass(frozen=True, slots=True)
class RunAudit:
    run_index: int
    tcf: str
    flags: tuple[tuple[str, str], ...]
    source: str
    rainfall: tuple[RainfallBoundary, ...]
    materials: tuple[MaterialDefinition, ...]
    soils: tuple[SoilDefinition, ...]
    findings: tuple[Finding, ...]
    # These are configured DB records, NOT a Cartesian product of active cells.
    spatial_combinations_verified: bool = False
    selected_inputs: tuple[SelectedInput, ...] = ()
    working_directory: str = ""


@dataclass(frozen=True, slots=True)
class RainfallAudit:
    runs: tuple[RunAudit, ...]
    rainfall_generation: RainfallGeneration | None = None

    def to_dict(self) -> dict[str, object]:
        """Return unambiguous structured evidence suitable for a JSON report."""
        document: dict[str, object] = {
            "schema_version": 1,
            "model_execution": False,
            "runs": [asdict(run) for run in self.runs],
        }
        if self.rainfall_generation is not None:
            document["rainfall_generation"] = self.rainfall_generation.to_dict()
        return document


class _GISAttributeReader(Protocol):
    """The read-only context manager exported by the installed PyTUFLOW GIS module."""

    def __enter__(self) -> _GISAttributeReader: ...

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> object: ...

    def __iter__(self) -> Iterator[Mapping[str, object]]: ...


def _text(value: object) -> str:
    if value is None:
        return ""
    text = str(value).strip()
    return "" if text.casefold() in {"nan", "none", "<na>"} else text


def _float(value: object) -> float | None:
    if not _text(value):
        return None
    try:
        number = float(str(value))
    except (ValueError, TypeError):
        return None
    return number if isfinite(number) else None


def _row_value(row: Mapping[str, object], name: str) -> object:
    return next((value for key, value in row.items() if key.casefold() == name.casefold()), None)


def _material_token(value: object) -> str:
    """Preserve explicit nonfinite tokens; only proven empty fields may default."""
    return "" if value is None else str(value).strip()


_MATERIAL_PAIR_FIELDS = frozenset({"rainfall losses", "rainfall loss parameters", "infiltration parameters"})


def _material_loss_pair(data: Mapping[str, object]) -> str | None:
    """Recognise documented/legacy materials CSV loss-column labels."""
    keys = [key for key in data if key.casefold() in _MATERIAL_PAIR_FIELDS]
    if len(keys) > 1:
        return None
    return _material_token(data[keys[0]]) if keys else ""


def _material_definition(material_id: int, data: Mapping[str, object]) -> MaterialDefinition:
    """Read material IL/CL, applying only documented TUFLOW optional defaults.

    Missing optional rainfall losses and fraction impervious mean 0, not an
    unknown value. Supplied but malformed values remain unresolved.
    """
    if data.get("__schema_unresolved__"):
        return MaterialDefinition(material_id, None, None, None, "unresolved")
    # PyTUFLOW's recognized materials schema permits an ID and Manning's n
    # alone. Optional rainfall losses and imperviousness then default to zero.
    # An unrecognized column set must still fail closed, not imply no losses.
    if not any(key.casefold() in ({"manning's n", "il", "cl"} | _MATERIAL_PAIR_FIELDS) for key in data):
        return MaterialDefinition(material_id, None, None, None, "unresolved")
    pair = _material_loss_pair(data)
    if pair is None:
        return MaterialDefinition(material_id, None, None, None, "unresolved")
    if pair:
        values = pair.strip('"').split(",")
        il, cl = (_float(value) for value in values) if len(values) == 2 else (None, None)
    else:
        raw_il = _material_token(_row_value(data, "IL"))
        raw_cl = _material_token(_row_value(data, "CL"))
        if raw_il or raw_cl:
            il, cl = _float(raw_il), _float(raw_cl)
        else:
            il, cl = 0.0, 0.0  # Omitted material rainfall-loss fields default to no loss.
    raw_impervious = _material_token(_row_value(data, "Fraction Impervious"))
    impervious = _float(raw_impervious) if raw_impervious else 0.0
    valid = il is not None and cl is not None and il >= 0 and cl >= 0
    if impervious is None or not 0 <= impervious <= 1:
        valid = False
    return MaterialDefinition(material_id, il, cl, impervious, "defined" if valid else "unresolved")


def _soil_definition(soil_id: int, data: Mapping[str, object]) -> SoilDefinition:
    method = _material_token(_row_value(data, "method")).upper()
    fields = tuple(sorted((str(key), _text(value)) for key, value in data.items() if str(key).casefold() != "method"))
    try:
        validated_soil_parameters(method, data)
    except ValueError:
        return SoilDefinition(soil_id, method, fields, "unresolved")
    return SoilDefinition(soil_id, method, fields, "defined")


def _db_rows(db: Any) -> list[tuple[object, dict[str, object]]]:
    frame = db.df
    columns: list[str] = [str(key) for key in frame.columns]
    if columns and all(isinstance(key, Integral) for key in frame.columns):
        # The pinned PyTUFLOW reader may retain positional numeric column names
        # for a headerless materials CSV. Use only a recognised database schema.
        raw_schema: object = getattr(getattr(db, "bs", db), "COLUMN_NAMES", None)
        schema: list[object] = (
            list(cast("Sequence[object]", raw_schema)) if isinstance(raw_schema, (list, tuple)) else []
        )
        if (
            len(schema) >= len(columns)
            and all(isinstance(name, str) for name in schema)
            and ("Rainfall Losses" in schema or {"IL", "CL"}.issubset(schema))
        ):
            columns = [str(value) for value in schema[: len(columns)]]
        else:
            return [(index, {"__schema_unresolved__": True}) for index, _ in frame.iterrows()]
    return [(index, dict(zip(columns, row.tolist(), strict=True))) for index, row in frame.iterrows()]


_MATERIAL_OPTIONAL_FIELDS = _MATERIAL_PAIR_FIELDS | {"il", "cl", "fraction impervious"}


def _blank_material_columns(header: tuple[str, ...], fields: list[str]) -> frozenset[str]:
    return frozenset(
        field
        for index, field in enumerate(header, 1)
        if field in _MATERIAL_OPTIONAL_FIELDS and (index >= len(fields) or not fields[index].strip())
    )


def _material_blank_evidence(path: Path) -> dict[int, frozenset[str]]:
    """Prove blank source tokens only; PyTUFLOW remains the value/schema reader.

    Pandas may collapse explicit NaN and blank fields to the same value.
    Match an explicit Material ID header and unique IDs before restoring
    genuine blanks. Unknown formats/ambiguous rows do not prove omission.
    """
    try:
        with path.open(encoding="utf-8-sig", newline="") as stream:
            return _material_blank_rows(csv.reader(stream, skipinitialspace=True))
    except (OSError, UnicodeError, csv.Error, ValueError):
        return {}


def _material_blank_rows(rows: Iterable[list[str]]) -> dict[int, frozenset[str]]:
    header: tuple[str, ...] = ()
    blanks: dict[int, frozenset[str]] = {}
    for fields in rows:
        if not fields:
            continue
        first = fields[0].strip()
        if first.lstrip("!# ").casefold() == "material id":
            names = tuple(value.strip().casefold() for value in fields[1:])
            if header or not names or len(set(names)) != len(names):
                return {}
            header = names
            continue
        if not first or first.startswith(("!", "#")):
            continue
        if not header:
            return {}
        material_id = int(first)
        if material_id in blanks:
            return {}
        blanks[material_id] = _blank_material_columns(header, fields)
    return blanks


def _material_rows(context: Any, findings: list[Finding], index: int) -> tuple[MaterialDefinition, ...]:
    try:
        mat = context.mat_file()
    except KeyError:
        findings.append(
            Finding(index, "NO_MATERIAL_DATABASE", "No active materials file; material losses not established")
        )
        return ()
    result: list[MaterialDefinition] = []
    source = getattr(mat, "fpath", None)
    blanks = _material_blank_evidence(Path(str(source))) if source is not None else {}
    for raw_id, row in _db_rows(mat):
        try:
            material_id = int(str(raw_id))
            for field in row:
                if field.casefold() in blanks.get(material_id, ()) and _material_token(row[field]).casefold() in {
                    "nan",
                    "<na>",
                }:
                    row[field] = None
            result.append(_material_definition(material_id, row))
        except (TypeError, ValueError) as exc:
            findings.append(Finding(index, "MATERIAL_UNRESOLVED", f"Material ID {raw_id}: {exc}"))
    if any(m.status == "unresolved" for m in result):
        findings.append(Finding(index, "MATERIAL_LOSS_UNRESOLVED", "Some defined material losses cannot be evaluated"))
    return tuple(result)


def _soil_rows(context: Any, findings: list[Finding], index: int) -> tuple[SoilDefinition, ...]:
    try:
        db = context.soils_file()
    except KeyError:
        return ()  # No soil infiltration database selected.
    result: list[SoilDefinition] = []
    rows = _db_rows(db)
    if not rows:
        findings.append(Finding(index, "SOIL_UNRESOLVED", "Selected soils database contains no usable definitions"))
    for raw_id, _ in rows:
        try:
            soil_id = int(str(raw_id))
            detail = db.value(soil_id)
            if not isinstance(detail, Mapping):
                message = "PyTUFLOW did not return soil parameters"
                raise ValueError(message)
            keys = cast("Mapping[object, object]", detail)
            if any(not isinstance(key, str) for key in keys):
                message = "PyTUFLOW soil parameters contain non-string keys"
                raise ValueError(message)
            definition = _soil_definition(soil_id, cast("Mapping[str, object]", detail))
            result.append(definition)
            if definition.status != "defined":
                findings.append(
                    Finding(
                        index,
                        "SOIL_UNRESOLVED",
                        f"Soil {soil_id}: invalid or incomplete {definition.method} parameters",
                    )
                )
        except (ValueError, TypeError, KeyError, NotImplementedError) as exc:
            findings.append(Finding(index, "SOIL_UNRESOLVED", f"Soil {raw_id}: {exc}"))
    return tuple(result)


def _gis_records(path: object) -> tuple[Mapping[str, object], ...]:
    """Read selected GIS attributes using PyTUFLOW's public context manager."""
    # PyTUFLOW exposes `gis` from pytuflow.util.__init__; there is no
    # pytuflow.util.gis submodule on the pinned wheel. Resolve the published
    # re-export and cast only at this untyped third-party boundary.
    gis: object = getattr(import_module("pytuflow.util"), "gis", None)
    reader: object = getattr(gis, "GISAttributes", None)
    if not callable(reader):
        message = "Installed PyTUFLOW does not provide util.gis.GISAttributes"
        raise ImportError(message)
    factory = cast("Callable[[object], _GISAttributeReader]", reader)
    with factory(path) as source:
        return tuple(dict(record) for record in source)


def _add_rainfall_location(
    locations: dict[str, tuple[str | None, str | None]],
    record: Mapping[str, object],
    source: object,
    index: int,
    findings: list[Finding],
    sources: dict[str, set[str]] | None = None,
) -> None:
    item = {str(key).casefold(): val for key, val in record.items()}
    name = _text(item.get("name"))
    if not name:
        findings.append(Finding(index, "BLANK_RF_NAME", f"Blank polygon rainfall name in {source}"))
        return
    if sources is not None:
        sources.setdefault(name, set()).add(str(source))
    factors = (_material_token(item.get("f1")) or None, _material_token(item.get("f2")) or None)
    if name in locations and locations[name] != factors:
        findings.append(Finding(index, "RF_FACTOR_CONFLICT", f"Different GIS factors for RF name {name}"))
        return
    for field, value in zip(("f1", "f2"), factors, strict=True):
        if value is not None and _float(value) is None:
            findings.append(Finding(index, "RF_FACTOR_UNRESOLVED", f"Non-numeric {field} for RF name {name}"))
    locations.setdefault(name, factors)


def _active_rainfall_names(
    context: Any,
    index: int,
    findings: list[Finding],
    sources: dict[str, set[str]] | None = None,
    global_names: set[str] | None = None,
) -> dict[str, tuple[str | None, str | None]]:
    """Get names from active GIS RF polygon features, not all BC database rows."""
    locations: dict[str, tuple[str | None, str | None]] = {}
    inputs = context.find_input(recursive=True)
    rf_inputs = [inp for inp in inputs if _text(getattr(inp, "lhs", "")).casefold() == "read gis rf"]
    unsupported = [
        _text(getattr(inp, "lhs", ""))
        for inp in inputs
        if (
            "rainfall" in _text(getattr(inp, "lhs", "")).casefold()
            or "rf" in _text(getattr(inp, "lhs", "")).casefold().split()
            or "sa_rf" in _text(getattr(inp, "lhs", "")).casefold().split()
        )
        and _text(getattr(inp, "lhs", "")).casefold()
        not in {"read gis rf", "global rainfall bc", "rainfall boundary factor"}
    ]
    if unsupported:
        findings.append(
            Finding(index, "OTHER_RAINFALL_INPUT", "Unassessed rainfall commands: " + ", ".join(unsupported))
        )
    for inp in rf_inputs:
        try:
            for path in inp.files:
                for record in _gis_records(path):
                    _add_rainfall_location(locations, record, path, index, findings, sources)
        except (OSError, ValueError, AttributeError, ImportError, RuntimeError) as exc:
            findings.append(Finding(index, "RF_GIS_UNRESOLVED", f"Cannot inspect {inp}: {exc}"))
    _add_global_rainfall(inputs, locations, index, findings, global_names)
    if not locations:
        findings.append(Finding(index, "NO_SUPPORTED_RF_GIS", "No supported RF boundary name resolved"))
    return locations


def _add_global_rainfall(
    inputs: Iterable[Any],
    locations: dict[str, tuple[str | None, str | None]],
    index: int,
    findings: list[Finding],
    global_names: set[str] | None,
) -> None:
    """Inventory simple global BCs without applying losses or certifying domains."""
    for item in inputs:
        if _text(getattr(item, "lhs", "")).casefold() != "global rainfall bc":
            continue
        name = _text(getattr(item, "value", getattr(item, "rhs", "")))
        if not name or name in locations:
            findings.append(Finding(index, "GLOBAL_RF_UNRESOLVED", f"Blank or duplicate global RF name: {name!r}"))
            continue
        locations[name] = (None, None)
        if global_names is not None:
            global_names.add(name)


def _boundary_factor(context: Any, findings: list[Finding], index: int) -> float | None:
    values = [
        _text(getattr(item, "value", getattr(item, "rhs", "")))
        for item in context.find_input(recursive=True)
        if _text(getattr(item, "lhs", "")).casefold() == "rainfall boundary factor"
    ]
    if not values:
        return 1.0
    factor = _float(values[0]) if len(values) == 1 else None
    if factor is None or factor < 0:
        findings.append(Finding(index, "GLOBAL_RF_FACTOR_UNRESOLVED", f"Ambiguous or invalid factor: {values}"))
        return None
    return factor


_BC_ALIASES = {
    "time": "column 1",
    "value": "column 2",
    "id": "column 2",
    "timeadd": "add col 1",
    "valuemult": "mult col 2",
    "valueadd": "add col 2",
}
_BC_ADJUSTMENTS = ("mult col 2", "add col 1", "add col 2")


def _bc_field_name(name: str) -> str:
    key = name.strip().casefold()
    return _BC_ALIASES.get(key, key)


def _bc_blank_evidence(database: Any) -> dict[str, frozenset[str]]:
    """Prove blanks in the standard BC CSV without replacing PyTUFLOW's reader."""
    source = getattr(database, "fpath", None)
    if source is None:
        return {}
    try:
        with Path(str(source)).open(encoding="utf-8-sig", newline="") as stream:
            return _bc_blank_rows(csv.reader(stream, skipinitialspace=True))
    except (OSError, UnicodeError, csv.Error):
        return {}


def _bc_blank_rows(rows: Iterable[list[str]]) -> dict[str, frozenset[str]]:
    iterator = iter(rows)
    first = next(iterator, None)
    if first is None:
        return {}
    header = tuple(_bc_field_name(field) for field in first)
    if not header or header[0] != "name" or len(header) != len(set(header)):
        return {}
    blanks: dict[str, frozenset[str]] = {}
    for fields in iterator:
        if not fields or not fields[0].strip() or fields[0].lstrip().startswith(("!", "#")):
            continue
        key = fields[0].strip().casefold()
        if key in blanks:
            return {}
        blanks[key] = frozenset(
            field
            for index, field in enumerate(header)
            if field in _BC_ADJUSTMENTS and (index >= len(fields) or not fields[index].strip())
        )
    return blanks


def _normalized_bc_row(row: Mapping[str, object], blanks: frozenset[str], *, verify_order: bool) -> dict[str, object]:
    normalized: dict[str, object] = {}
    for field, value in row.items():
        key = _bc_field_name(field)
        if key in normalized:
            message = f"Ambiguous BC database column {field!r}"
            raise ValueError(message)
        if key in blanks and _material_token(value).casefold() in {"nan", "<na>"}:
            normalized[key] = None
        else:
            normalized[key] = value
    expected = ("source", "column 1", "column 2", "add col 1", "mult col 2", "add col 2")
    if verify_order and tuple(normalized)[: min(len(normalized), len(expected))] != expected[: len(normalized)]:
        message = "BC database columns do not match the pinned reader's supported positional schema"
        raise ValueError(message)
    return normalized


def _bc_adjustments(row: Mapping[str, object]) -> tuple[float, float, float]:
    """Return validated (time addition, value multiplier, value addition)."""
    values: list[float] = []
    for field, default in (("Add Col 1", 0.0), ("Mult Col 2", 1.0), ("Add Col 2", 0.0)):
        raw = _row_value(row, field)
        number = _float(raw) if _material_token(raw) else default
        if number is None:
            message = f"Nonfinite/invalid explicit BC adjustment {field}={raw!r}"
            raise ValueError(message)
        values.append(number)
    return values[0], values[1], values[2]


def _series_columns(resolved: Any, column: str) -> tuple[tuple[float, ...], tuple[float, ...]]:
    if not column or not hasattr(resolved, "columns"):
        message = "Rainfall series or value column not resolved"
        raise ValueError(message)
    candidates = [key for key in resolved.columns if str(key).casefold() == column.casefold()]
    if len(candidates) != 1:
        message = f"Expected exactly one rainfall column {column!r}"
        raise ValueError(message)
    return tuple(float(val) for val in resolved.index), tuple(float(val) for val in resolved[candidates[0]])


def _floating_bc_series(
    database: Any, name: str, column: str, adjustments: tuple[float, float, float]
) -> tuple[tuple[float, ...], tuple[float, ...]]:
    """Read the same resolved source via the public PyTUFLOW base run state.

    PyTUFLOW 1.3.1 assigns adjusted values into the original pandas columns;
    pandas 3 refuses fractional results in integer columns. The base method
    retains the dependency's source, event, column and time-index resolution,
    but returns the unadjusted series. Apply the validated factors once, in the
    same order, using floats instead of mutating the input frame.
    """
    from pytuflow import BCDatabaseRunState, DatabaseRunState

    if not isinstance(database, BCDatabaseRunState) or "|" in name:
        message = "Floating-point BC fallback requires a standard resolved non-group database series"
        raise ValueError(message)
    raw = DatabaseRunState.value(database, name)
    times, values = _series_columns(raw, column)
    time_add, multiplier, value_add = adjustments
    return tuple(time + time_add for time in times), tuple(value * multiplier + value_add for value in values)


def _bc_series(database: Any, name: str, row: Mapping[str, object], column: str) -> tuple[tuple[float, float], ...]:
    """Delegate adjusted series, with a bounded compatibility path for integer dtypes."""
    adjustments = _bc_adjustments(row)
    try:
        times, values = _series_columns(database.value(name), column)
    except (TypeError, ValueError) as exc:
        detail = str(exc).casefold()
        if "invalid value" not in detail or "dtype" not in detail:
            raise
        times, values = _floating_bc_series(database, name, column, adjustments)
    if not values or not all(isfinite(val) and val >= 0 for val in values):
        message = "Nonfinite, negative or empty rainfall increments"
        raise ValueError(message)
    if not all(isfinite(val) for val in times) or any(a >= b for a, b in pairwise(times)):
        message = "BC-adjusted time coordinates must be finite and strictly increasing"
        raise ValueError(message)
    return tuple(zip(times, values, strict=True))


def _factored_sum(depth: float | None, factor: float | None) -> float | None:
    if depth is None or factor is None:
        return None
    total = depth * factor
    return total if isfinite(total) else None


def _rainfall_rows(context: Any, findings: list[Finding], index: int) -> tuple[RainfallBoundary, ...]:
    sources: dict[str, set[str]] = {}
    global_names: set[str] = set()
    selected = _active_rainfall_names(context, index, findings, sources, global_names)
    if not selected:
        return ()
    try:
        database = context.bc_dbase()
    except KeyError:
        findings.append(
            Finding(index, "NO_BC_DATABASE", "RF GIS names cannot be resolved without an active BC database")
        )
        return ()
    boundary_factor = _boundary_factor(context, findings, index)
    by_name = {str(key).casefold(): row for key, row in _db_rows(database)}
    rainfall: list[RainfallBoundary] = []
    blank_adjustments = _bc_blank_evidence(database)
    for name, (f1, f2) in sorted(selected.items()):
        selector, group = name.split("|", 1) if "|" in name else ("", name)
        row = by_name.get(group.strip().casefold())
        if row is None:
            findings.append(Finding(index, "RF_BC_MISSING", f"No active BC database row for RF name {name}"))
            continue
        data_sum: float | None = None
        series: tuple[tuple[float, float], ...] = ()
        column = _text(_row_value(row, "Column 2")) or selector.strip()
        resolved_sources: tuple[str, ...] = ()
        try:
            row = _normalized_bc_row(
                row,
                blank_adjustments.get(group.strip().casefold(), frozenset()),
                verify_order=hasattr(database, "entries"),
            )
            column = _text(_row_value(row, "Column 2")) or selector.strip()
            series = _bc_series(database, name, row, column)
            data_sum = fsum(value for _, value in series)
            if hasattr(database, "entries"):
                resolved_sources = tuple(str(path) for path in database[group.strip()].files)
        except (ValueError, TypeError, KeyError, OSError, AttributeError, NotImplementedError, OverflowError) as exc:
            data_sum = None
            series = ()
            findings.append(Finding(index, "RF_SERIES_UNRESOLVED", f"{name}: {exc}"))
        boundary_total = _factored_sum(data_sum, boundary_factor)
        if data_sum is not None and boundary_factor is not None and boundary_total is None:
            findings.append(Finding(index, "GLOBAL_RF_FACTOR_UNRESOLVED", f"Nonfinite factored total for {name}"))
        rainfall.append(
            RainfallBoundary(
                name=name,
                source=_text(_row_value(row, "Source")),
                column=column,
                database_multiplier=_material_token(_row_value(row, "Mult Col 2")) or "1",
                database_addition=_material_token(_row_value(row, "Add Col 2")) or "0",
                gis_f1=f1,
                gis_f2=f2,
                bc_adjusted_sum_mm=data_sum,
                spatially_adjusted_sum_mm=None,
                status="bc-adjusted-only" if data_sum is not None else "unresolved",
                gis_sources=tuple(sorted(sources.get(name, ()))),
                bc_database=_text(getattr(database, "fpath", None)) or None,
                time_column=_text(_row_value(row, "Column 1")),
                database_time_addition=_material_token(_row_value(row, "Add Col 1")) or "0",
                bc_adjusted_series=series,
                resolved_sources=resolved_sources,
                boundary_kind="global" if name in global_names else "gis-polygon",
                global_boundary_factor=boundary_factor,
                boundary_factored_sum_mm=boundary_total,
            )
        )
    if rainfall:
        findings.append(
            Finding(
                index,
                "SPATIAL_RF_UNVERIFIED",
                "GIS/global factors and effective cell-level rainfall are not yet verified",
            )
        )
    return tuple(rainfall)


def _selected_file(value: object) -> SelectedFile:
    """Use the public resolved path/layer identity when PyTUFLOW exposes it."""
    path = str(getattr(value, "dbpath", value))
    layer = _text(getattr(value, "lyrname", None)) or None
    return SelectedFile(path, layer)


def _relevant_command(command: str) -> bool:
    tokens = set(command.casefold().split())
    return bool(
        tokens.intersection(
            {
                "rainfall",
                "rf",
                "sa_rf",
                "mat",
                "material",
                "materials",
                "soil",
                "soils",
                "groundwater",
                "gwd",
                "gwl",
                "interflow",
            }
        )
        or command.casefold()
        in {
            "bc database",
            "units",
            "cell size",
            "grid size (x,y)",
            "grid origin",
            "grid orientation",
            "set code",
            "read gis code",
            "read grid code",
            "sgs",
            "quadtree control file",
            "start 2d domain",
            "end 2d domain",
        }
    )


def selected_input_inventory(context: Any) -> tuple[SelectedInput, ...]:
    """Retain PyTUFLOW's recursively selected command order and source identities."""
    selected: list[SelectedInput] = []
    for item in context.find_input(recursive=True):
        command = _text(getattr(item, "lhs", None))
        if not _relevant_command(command):
            continue
        parent = getattr(item, "parent", None)
        source = getattr(item, "trd", None) or getattr(parent, "fpath", None)
        line = getattr(item, "line_number", None)
        selected.append(
            SelectedInput(
                command=command,
                value=_text(getattr(item, "value", getattr(item, "rhs", None))),
                control_file=_text(source) or None,
                line_number=line if isinstance(line, int) and line > 0 else None,
                files=tuple(_selected_file(path) for path in getattr(item, "files", ())),
            )
        )
    return tuple(selected)


def _require_metric_units(inputs: Sequence[SelectedInput]) -> None:
    for item in inputs:
        if item.command.casefold() == "units" and item.value.casefold() not in {"metric", "si"}:
            message = f"Unsupported model units: {item.value!r}; millimetre totals cannot be certified"
            raise ValueError(message)


def _rainfall_model(path: Path) -> Any:
    """Let PyTUFLOW load one unconditional BC Event File if its TCF reader missed the alias."""
    from pytuflow import TCF, TEF

    model: Any = TCF(path)
    # PyPI 1.4.1 retains the input but only loads events for "Event File".
    # The accepted fork already loads both. Never merge competing event databases.
    declarations = model.find_input(lhs=r"(?i)^(?:bc )?event file$", regex=True)
    for item in declarations:
        root = item.parent is model and not item.trd and [scope.type for scope in item.scope] == ["GLOBAL"]
        if item.cf or item.lhs.casefold() != "bc event file":
            if root and item.has_missing_files:
                message = f"Missing event file: {item.value}"
                raise ValueError(message)
            continue
        if len(declarations) != 1 or model.config.event_db:
            message = "Ambiguous event file declarations"
            raise ValueError(message)
        files = tuple(item.files)
        if not root or not item.resolved or len(files) != 1 or not Path(files[0]).is_file():
            message = f"Expected one unconditional BC Event File in the root TCF, found {item.value}"
            raise ValueError(message)
        model.config.event_db.update(TEF.parse_event_file(files[0], model.config))
    return model


def audit_command_plan(
    plan: CommandPlan,
    *,
    model_factory: Callable[[Path], Any] | None = None,
    rainfall_manifests: Sequence[Path] = (),
    region_layers: Sequence[RegionLayer] = (),
    catchment_inventory: Path | None = None,
) -> RainfallAudit:
    """Inspect selected model inputs for each inert planned run, without launching TUFLOW.

    ``model_factory`` permits fixture injection; production uses PyTUFLOW.TCF.
    Failures are retained per run rather than presenting partial evidence as PASS.
    Explicit local rainfall manifests add generation evidence to resolved rainfall only.
    """
    if catchment_inventory is not None and not region_layers:
        msg = "Catchment review requires at least one region layer"
        raise ValueError(msg)
    if region_layers and not rainfall_manifests:
        msg = "Region review requires an explicit rainfall manifest"
        raise ValueError(msg)
    if model_factory is None:
        model_factory = _rainfall_model
    cached: dict[str, Any] = {}
    audited: list[RunAudit] = []
    for run in plan.runs:
        findings: list[Finding] = []
        rainfall: tuple[RainfallBoundary, ...] = ()
        materials: tuple[MaterialDefinition, ...] = ()
        soils: tuple[SoilDefinition, ...] = ()
        selected_inputs: tuple[SelectedInput, ...] = ()
        try:
            key = str(run.tcf)
            if key not in cached:
                cached[key] = model_factory(Path(key))
            context = cached[key].context(run.flags)
            selected_inputs = selected_input_inventory(context)
            _require_metric_units(selected_inputs)
            rainfall = _rainfall_rows(context, findings, run.index)
            materials = _material_rows(context, findings, run.index)
            soils = _soil_rows(context, findings, run.index)
            findings.append(
                Finding(
                    run.index,
                    "SPATIAL_COMBINATION_UNRESOLVED",
                    "Defined material/soil rows are not proof of active cell pairings",
                )
            )
        except Exception as exc:  # noqa: BLE001 - external PyTUFLOW parsing errors are per-run findings
            findings.append(Finding(run.index, "MODEL_CONTEXT_UNRESOLVED", f"{type(exc).__name__}: {exc}"))
        audited.append(
            RunAudit(
                run_index=run.index,
                tcf=str(run.tcf),
                flags=run.flag_pairs,
                source=f"{run.source}:{run.line_start}",
                rainfall=rainfall,
                materials=materials,
                soils=soils,
                findings=tuple(findings),
                selected_inputs=selected_inputs,
                working_directory=str(run.working_directory),
            )
        )
    generation = (
        associate_generation(audited, rainfall_manifests, region_layers, catchment_inventory)
        if rainfall_manifests
        else None
    )
    return RainfallAudit(tuple(audited), generation)


def _rainfall_inventory_complete(run: RunAudit) -> bool:
    """Exclude incomplete selections, not just their unresolved subset."""
    invalid_codes = {
        "BLANK_RF_NAME",
        "RF_FACTOR_CONFLICT",
        "RF_FACTOR_UNRESOLVED",
        "RF_GIS_UNRESOLVED",
        "RF_BC_MISSING",
        "RF_SERIES_UNRESOLVED",
        "NO_BC_DATABASE",
        "NO_SUPPORTED_RF_GIS",
        "OTHER_RAINFALL_INPUT",
        "GLOBAL_RF_UNRESOLVED",
        "GLOBAL_RF_FACTOR_UNRESOLVED",
        "MODEL_CONTEXT_UNRESOLVED",
    }
    return (
        bool(run.rainfall)
        and not any(finding.code in invalid_codes for finding in run.findings)
        and all(item.status == "bc-adjusted-only" for item in run.rainfall)
    )


def factor_groups(audit: RainfallAudit) -> dict[tuple[tuple[str, ...], ...], tuple[int, ...]]:
    """Group same selected factors, deliberately ignoring event-specific depths."""
    groups: dict[tuple[tuple[str, ...], ...], list[int]] = defaultdict(list)
    for run in audit.runs:
        if not _rainfall_inventory_complete(run):
            continue
        signature = tuple(
            sorted(
                (
                    b.name,
                    b.boundary_kind,
                    b.database_multiplier,
                    b.database_addition,
                    b.database_time_addition,
                    b.gis_f1 or "",
                    b.gis_f2 or "",
                    str(b.global_boundary_factor),
                )
                for b in run.rainfall
            )
        )
        groups[signature].append(run.run_index)
    return {key: tuple(values) for key, values in groups.items()}


def forcing_groups(audit: RainfallAudit) -> dict[tuple[RainfallBoundary, ...], tuple[int, ...]]:
    """Group identical selected BC forcing definitions, not effective spatial rainfall."""
    groups: dict[tuple[RainfallBoundary, ...], list[int]] = defaultdict(list)
    for run in audit.runs:
        if _rainfall_inventory_complete(run) and all(b.bc_adjusted_series for b in run.rainfall):
            groups[run.rainfall].append(run.run_index)
    return {key: tuple(values) for key, values in groups.items()}
