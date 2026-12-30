"""Check the shared scientific documentation policy without importing GIS launchers."""

import runpy
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

_POLICY = runpy.run_path(str(Path(__file__).parents[1] / "repo-scripts" / "check_scientific_docstrings.py"))


def example(*, value: float) -> float:
    """Stand in for a scientific function with a keyword-only argument."""
    return value


def test_scientific_contract() -> None:
    """Require structure without mandating irrelevant sections or procedure returns."""
    expected = (
        "GL06 GL07 GL08 PR01 PR02 PR03 PR04 PR05 PR06 PR07 PR08 PR09 PR10 RT01 RT02 RT03 RT04 RT05 YD01 SA02 SA03 SA04"
    )
    errors = [(code, "problem") for code in (expected + " SA01 EX01 ES01").split()]
    findings = _POLICY["findings"]
    problems = [f"{code} problem" for code in expected.split()]
    assert findings(example, errors) == problems
    assert findings(test_scientific_contract, errors) == [item for item in problems if not item.startswith("RT01")]


def test_validation_detects_incomplete_parameter_and_missing_return() -> None:
    """Exercise the real parser wherever the documentation dependencies are installed."""
    validate = pytest.importorskip("numpydoc.validate").validate
    errors = validate(f"{__name__}.incomplete_contract")["errors"]
    problems = _POLICY["findings"](incomplete_contract, errors)
    assert {problem.split()[0] for problem in problems} >= {"PR04", "PR07", "RT01"}


def test_missing_docstring_cannot_bypass_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    """A missing docstring short-circuits all parameter and return checks."""
    validate = pytest.importorskip("numpydoc.validate").validate
    monkeypatch.setattr(example, "__doc__", None)
    errors = validate(f"{__name__}.example")["errors"]
    assert any(problem.startswith("GL08 ") for problem in _POLICY["findings"](example, errors))


def incomplete_contract(value: float) -> float:
    """Return a value with deliberately incomplete documentation.

    Parameters
    ----------
    value
    """
    return value


def test_coverage_guard() -> None:
    check = _POLICY["check_coverage"]
    assert check("contracts", 4, 4)
    assert check("contracts", 5, 4)
    assert not check("examples", 3, 4)
    with pytest.raises(ValueError, match="positive"):
        check("examples", 0, 0)


def test_only_successful_example_calls_count() -> None:
    counter = _POLICY["ExampleCounter"]()
    for phase, passed in [("setup", True), ("call", False), ("call", True), ("teardown", True)]:
        counter.pytest_runtest_logreport(SimpleNamespace(when=phase, passed=passed))
    assert counter.passed == 1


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
