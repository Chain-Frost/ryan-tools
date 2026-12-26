"""Preserve pandas axis labels, categorical types and nulls across Parquet round trips."""

from __future__ import annotations

import math
from datetime import date, datetime
from pathlib import Path
from typing import Any, cast

import pandas as pd
from pandas import DataFrame, MultiIndex


def portable_frame(frame: DataFrame) -> DataFrame:
    """Make NumPy scalar column-axis labels compatible with Arrow pandas metadata."""
    portable = frame.copy(deep=False)
    if isinstance(portable.columns, MultiIndex):
        axis_names = cast("list[object]", portable.columns.names)
        names: list[str | None] = [str(name) if name is not None else None for name in axis_names]
        portable.columns = portable.columns.set_names(names)
    else:
        column_name: object = portable.columns.name
        if column_name is not None:
            # Assign a new axis; shallow copies may share the original Index.
            portable.columns = portable.columns.set_names([str(column_name)])
    return portable


def _encode_category(value: object) -> dict[str, object]:  # noqa: C901
    """JSON-safe, explicitly typed category scalar; reject unsupported lossy values."""
    if isinstance(value, bool):
        return {"type": "bool", "value": value}
    if isinstance(value, str):
        return {"type": "str", "value": value}
    if isinstance(value, int):
        return {"type": "int", "value": value}
    if isinstance(value, float):
        if not math.isfinite(value):
            message = "Non-finite categorical values are unsupported"
            raise ValueError(message)
        return {"type": "float", "value": value}
    if isinstance(value, pd.Timestamp):
        return {"type": "timestamp", "value": value.isoformat()}
    if isinstance(value, pd.Timedelta):
        return {"type": "timedelta", "value": value.isoformat()}
    if isinstance(value, datetime):
        return {"type": "datetime", "value": value.isoformat()}
    if isinstance(value, date):
        return {"type": "date", "value": value.isoformat()}
    if isinstance(value, Path):
        return {"type": "path", "value": str(value)}
    message = f"Unsupported categorical scalar for Parquet directory: {type(value).__name__}"
    raise ValueError(message)


def _decode_category(raw: object) -> object:  # noqa: C901
    if not isinstance(raw, dict):
        message = "Invalid Parquet directory categorical scalar"
        raise ValueError(message)
    value = cast("dict[str, object]", raw)
    kind = value.get("type")
    payload = value.get("value")
    if kind == "bool" and isinstance(payload, bool):
        return payload
    if kind == "str" and isinstance(payload, str):
        return payload
    if kind == "int" and type(payload) is int:
        return payload
    if kind == "float" and type(payload) in {float, int} and math.isfinite(cast("float", payload)):
        return float(cast("float | int", payload))
    if not isinstance(payload, str):
        message = "Invalid Parquet directory categorical scalar value"
        raise ValueError(message)
    if kind == "timestamp":
        return pd.Timestamp(payload)
    if kind == "timedelta":
        return pd.Timedelta(payload)
    if kind == "datetime":
        return datetime.fromisoformat(payload)
    if kind == "date":
        return date.fromisoformat(payload)
    if kind == "path":
        return Path(payload)
    message = f"Unsupported Parquet directory categorical scalar kind: {kind!r}"
    raise ValueError(message)


def _category_contract(dtype: object) -> dict[str, object] | None:
    if not isinstance(dtype, pd.CategoricalDtype):
        return None
    categories: pd.Index[Any] | None = cast("pd.Index[Any] | None", dtype.categories)
    if categories is None:
        message = "Categorical dtype has no categories"
        raise ValueError(message)
    values = cast("list[object]", categories.tolist())
    return {
        "index_dtype": str(categories.dtype),
        "values": [_encode_category(value) for value in values],
    }


def _restore_path_scalar(item: object) -> object:
    return Path(item) if isinstance(item, str) else item


def rehydrate_categories(frame: DataFrame, contract: object) -> DataFrame:  # noqa: C901
    """Reinstate categorical dtype and unused categories lost by Arrow conversions."""
    if not isinstance(contract, dict):
        message = "Invalid Parquet directory DataFrame contract"
        raise ValueError(message)
    metadata = cast("dict[str, object]", contract)
    categories_raw = metadata.get("categories")
    ordered_raw = metadata.get("categorical_ordered")
    if not isinstance(categories_raw, list) or not isinstance(ordered_raw, list):
        message = "Missing Parquet directory categorical metadata"
        raise ValueError(message)
    categories_list = cast("list[object]", categories_raw)
    ordered_list = cast("list[object]", ordered_raw)
    if len(frame.columns) != len(categories_list) or len(ordered_list) != len(categories_list):
        message = "Parquet directory categorical column inventory mismatch"
        raise ValueError(message)
    for name, raw, ordered in zip(frame.columns, categories_list, ordered_list, strict=True):
        if raw is None:
            if ordered is not None:
                message = "Invalid Parquet directory non-categorical ordered field"
                raise ValueError(message)
            continue
        if not isinstance(raw, dict) or not isinstance(ordered, bool):
            message = "Invalid Parquet directory categorical field"
            raise ValueError(message)
        spec = cast("dict[str, object]", raw)
        dtype_string: object = spec.get("index_dtype")
        values_raw: object = spec.get("values")
        if not isinstance(dtype_string, str) or not isinstance(values_raw, list):
            message = "Invalid Parquet directory categorical category specification"
            raise ValueError(message)
        categories = [_decode_category(item) for item in cast("list[object]", values_raw)]
        category_index = pd.Index(categories, dtype=dtype_string)
        category_dtype = pd.CategoricalDtype(categories=category_index, ordered=ordered)
        source = frame[name]
        if any(isinstance(item, Path) for item in categories):
            source = source.map(_restore_path_scalar)
        before = int(source.notna().sum())
        restored = source.astype(category_dtype)
        if int(restored.notna().sum()) != before:
            message = f"Parquet category restoration would lose values in column {name!r}"
            raise ValueError(message)
        frame[name] = restored
    names = metadata.get("column_names")
    if not isinstance(names, list) or len(cast("list[object]", names)) != frame.columns.nlevels:
        message = "Invalid Parquet column-axis names"
        raise ValueError(message)
    decoded_names = [None if name is None else _decode_category(name) for name in cast("list[object]", names)]
    frame.columns = frame.columns.set_names(decoded_names)
    nulls = metadata.get("object_na_positions")
    if not isinstance(nulls, list) or len(cast("list[object]", nulls)) != len(frame.columns):
        message = "Invalid Parquet object null metadata"
        raise ValueError(message)
    for column, positions in enumerate(cast("list[object]", nulls)):
        if not isinstance(positions, list):
            message = "Invalid Parquet object null positions"
            raise ValueError(message)
        missing = frame.iloc[:, column].isna()
        for row in cast("list[object]", positions):
            if (
                type(row) is not int
                or not 0 <= row < len(frame)
                or not pd.api.types.is_object_dtype(frame.dtypes.iloc[column])
            ):
                message = "Invalid Parquet object null position"
                raise ValueError(message)
            if not missing.iloc[row]:
                message = "Parquet object null metadata would replace a value"
                raise ValueError(message)
            frame.iloc[row, column] = pd.NA
    return frame


def _axis_name(value: object) -> dict[str, object] | None:
    if value is None:
        return None
    # Native pandas axis names may be NumPy integer scalars.
    if hasattr(value, "item"):
        value = cast("Any", value).item()
    return _encode_category(value)


def frame_contract(frame: DataFrame) -> dict[str, object]:
    index_dtypes = (
        [str(level.dtype) for level in frame.index.levels]
        if isinstance(frame.index, MultiIndex)
        else [str(frame.index.dtype)]
    )
    return {
        "column_names": [_axis_name(name) for name in frame.columns.names],
        "object_na_positions": [
            [i for i, value in enumerate(frame.iloc[:, column]) if value is pd.NA]
            if pd.api.types.is_object_dtype(dtype)
            else []
            for column, dtype in enumerate(frame.dtypes)
        ],
        "columns": [str(column) for column in frame.columns],
        "dtypes": [str(dtype) for dtype in frame.dtypes],
        "categorical_ordered": [
            dtype.ordered if isinstance(dtype, pd.CategoricalDtype) else None for dtype in frame.dtypes
        ],
        "categories": [_category_contract(dtype) for dtype in frame.dtypes],
        "non_nulls": [int(value) for value in frame.notna().sum(axis=0).tolist()],
        "index_kind": type(frame.index).__name__,
        "index_names": [str(name) if name is not None else None for name in frame.index.names],
        "index_dtypes": index_dtypes,
        "rows": len(frame),
    }
