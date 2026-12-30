"""Check the shared scientific documentation policy without importing GIS launchers."""

import runpy
import sys
from pathlib import Path

import pytest

_POLICY = runpy.run_path(str(Path(__file__).parents[1] / "repo-scripts" / "check_scientific_docstrings.py"))


def example(*, value: float) -> float:
    """Stand in for a scientific function with a keyword-only argument."""
    return value


def test_scientific_contract() -> None:
    """Keep all five checks for values and allow a correctly annotated procedure."""
    errors = [(code, "problem") for code in ("PR01", "PR02", "PR03", "RT01", "RT03", "EX01")]
    findings = _POLICY["findings"]
    expected = ["PR01 problem", "PR02 problem", "PR03 problem", "RT01 problem", "RT03 problem"]
    assert findings(example, errors) == expected
    assert findings(test_scientific_contract, errors) == [item for item in expected if not item.startswith("RT01")]


def test_discovery_excludes_imports_and_private_helpers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Include locally defined public functions once, even when re-exported."""
    module = sys.modules[__name__]
    monkeypatch.setattr(module, "alias", example, raising=False)
    monkeypatch.setattr(module, "imported", runpy.run_path, raising=False)
    functions = _POLICY["public_functions"](module)
    assert "example" in functions
    assert "alias" not in functions
    assert "run_path" not in functions


class ContractExample:
    def instance(self, value: float) -> float:
        return value

    @classmethod
    def construct(cls) -> "ContractExample":
        return cls()

    @staticmethod
    def scale(value: float) -> float:
        return value * 2

    @property
    def derived(self) -> float:
        pytest.fail("Discovery must not execute a property")


class ChildExample(ContractExample):
    pass


@pytest.mark.parametrize("name", ["instance", "construct", "scale"])
def test_explicit_method_kinds(name: str) -> None:
    method = _POLICY["declared_method"](f"{__name__}.ContractExample.{name}")
    assert method.__qualname__ == f"ContractExample.{name}"


@pytest.mark.parametrize("name", ["ContractExample.derived", "ChildExample.instance", "ContractExample.missing"])
def test_properties_inherited_and_missing_methods_are_not_counted(name: str) -> None:
    with pytest.raises(ValueError, match="declared"):
        _POLICY["declared_method"](f"{__name__}.{name}")
