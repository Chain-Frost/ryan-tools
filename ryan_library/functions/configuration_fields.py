"""Shared field checks for JSON and TOML engineering project files."""

from typing import cast


def require_mapping(value: object, name: str) -> dict[str, object]:
    if not isinstance(value, dict):
        msg = f"{name} must be an object/table."
        raise ValueError(msg)
    raw = cast("dict[object, object]", value)
    if not all(isinstance(key, str) for key in raw):
        msg = f"{name} must contain only string keys."
        raise ValueError(msg)
    return cast("dict[str, object]", raw)


def reject_unknown(data: dict[str, object], allowed: set[str], name: str) -> None:
    if unknown := sorted(data.keys() - allowed):
        msg = f"{name} contains unknown field(s): {', '.join(unknown)}."
        raise ValueError(msg)


def require_array(value: object, name: str) -> list[object]:
    if not isinstance(value, list):
        msg = f"{name} must be an array."
        raise ValueError(msg)
    return cast("list[object]", value)


def require_text(data: dict[str, object], key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str) or not value.strip():
        msg = f"{key} must be nonempty text."
        raise ValueError(msg)
    return value.strip()


def require_number(data: dict[str, object], key: str) -> float:
    value = data.get(key)
    if isinstance(value, bool) or not isinstance(value, (float, int)):
        msg = f"{key} must be numeric."
        raise ValueError(msg)
    return float(value)


def require_integer(data: dict[str, object], key: str, default: int | None = None) -> int:
    value = data.get(key, default)
    if isinstance(value, bool) or not isinstance(value, int):
        msg = f"{key} must be an integer."
        raise ValueError(msg)
    return value


def optional_number(data: dict[str, object], key: str) -> float | None:
    return None if data.get(key) is None else require_number(data, key)
