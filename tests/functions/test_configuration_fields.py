"""Crossing and floodway project files use identical primitive field rules."""

import pytest

from ryan_library.functions.configuration_fields import (
    optional_number,
    reject_unknown,
    require_array,
    require_integer,
    require_mapping,
    require_number,
    require_text,
)


def test_field_types_and_missing_values() -> None:
    fields = require_mapping({"label": "  site  ", "depth": 3}, "site")
    assert require_text(fields, "label") == "site"
    assert require_number(fields, "depth") == 3.0
    assert optional_number(fields, "width") is None
    assert require_integer(fields, "count", 1) == 1
    assert require_array([fields], "sites") == [fields]
    with pytest.raises(ValueError, match=r"unknown field.*depth"):
        reject_unknown(fields, {"label"}, "site")
    with pytest.raises(ValueError, match="only string keys"):
        require_mapping({1: "invalid"}, "site")


@pytest.mark.parametrize("value", [False, True, "1", None])
def test_number_fields_reject_non_numeric_inputs(value: object) -> None:
    with pytest.raises(ValueError, match="depth must be numeric"):
        require_number({"depth": value}, "depth")
    with pytest.raises(ValueError, match="count must be an integer"):
        require_integer({"count": value}, "count")
