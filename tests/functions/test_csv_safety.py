"""Formula escaping preserves the caller's explicitly chosen numeric-text policy."""

import pytest

from ryan_library.functions.csv_safety import safe_cell


@pytest.mark.parametrize("value", [None, 0, -22.5, "", "reference A"])
def test_safe_values_are_preserved(value: object) -> None:
    assert safe_cell(value) is value


@pytest.mark.parametrize("value", ["-22.5", " +.5e-2 ", "-0."])
def test_signed_numeric_text_requires_opt_in(value: str) -> None:
    assert safe_cell(value) == "'" + value
    assert safe_cell(value, allow_signed_numeric_text=True) == value


@pytest.mark.parametrize("value", ["  =2+1", "\t+1+1", "-2*3", " @SUM(A1)", "+inf", "-1e400", "+1_000"])
def test_formula_like_text_is_escaped_even_with_numeric_opt_in(value: str) -> None:
    assert safe_cell(value, allow_signed_numeric_text=True) == "'" + value
