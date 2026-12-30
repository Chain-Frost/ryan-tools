"""Check how legacy stubs handle incidental imports across specialist releases."""

import runpy
from pathlib import Path

import pytest

_GENERATOR = Path(__file__).parents[1] / "repo-scripts" / "migration" / "generate_compatibility.py"
_exports = runpy.run_path(str(_GENERATOR))["module_exports"]


@pytest.mark.parametrize("source", ["", "from .._internal import helper", "from ._internal import helper as _helper"])
def test_private_import_can_vary_by_release(tmp_path: Path, source: str) -> None:
    module = tmp_path / "owner.py"
    module.write_text(source + "\nvalue = 1\n", encoding="utf-8")
    assert _exports(module, ("_internal.helper",)) == (["value"], None)


@pytest.mark.parametrize(
    "source",
    [
        "from ._internal import helper as helper",
        "from .other import helper",
        "from _internal import helper",
        "helper = 1",
    ],
)
def test_intentional_exports_remain_visible(tmp_path: Path, source: str) -> None:
    module = tmp_path / "owner.py"
    module.write_text(source, encoding="utf-8")
    assert _exports(module, ("_internal.helper",)) == (["helper"], None)


def test_explicit_contracts_remain_strict(tmp_path: Path) -> None:
    module = tmp_path / "owner.py"
    module.write_text("from ._internal import helper\n__all__ = ['helper']\n", encoding="utf-8")
    for exclusions in [("_internal.helper",), ("missing",)]:
        with pytest.raises(ValueError, match="Undeclared exports"):
            _exports(module, exclusions)


@pytest.mark.parametrize(
    ("source", "names"),
    [
        ("", ["value"]),
        ("from typing import Self", ["value"]),
        ("from typing import Self as Self", ["Self", "value"]),
        ("from .typing import Self", ["Self", "value"]),
        ("Self = 1", ["Self", "value"]),
    ],
)
def test_qualified_absolute_exclusion_preserves_explicit_bindings(
    tmp_path: Path, source: str, names: list[str]
) -> None:
    module = tmp_path / "owner.py"
    module.write_text(source + "\nvalue = 1\n", encoding="utf-8")
    assert _exports(module, ("absolute:typing.Self",)) == (names, None)
