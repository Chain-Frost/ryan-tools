"""Float coercion and basic bounds shared by engineering data models."""

from math import isfinite


def finite_float(value: float, name: str, *, requirement: str = "finite") -> float:
    """Coerce a finite value with an optional caller-specific diagnostic."""
    result = float(value)
    if not isfinite(result):
        msg = f"{name} must be {requirement}."
        raise ValueError(msg)
    return result


def nonnegative_float(value: float, name: str, *, requirement: str | None = None) -> float:
    """Coerce a finite value greater than or equal to zero."""
    result = finite_float(value, name, requirement=requirement or "finite")
    if result < 0.0:
        msg = f"{name} must be {requirement or 'non-negative'}."
        raise ValueError(msg)
    return result


def positive_float(value: float, name: str, *, requirement: str | None = None) -> float:
    """Coerce a finite value greater than zero."""
    result = finite_float(value, name, requirement=requirement or "finite")
    if result <= 0.0:
        msg = f"{name} must be {requirement or 'strictly positive'}."
        raise ValueError(msg)
    return result
