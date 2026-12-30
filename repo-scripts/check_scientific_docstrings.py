"""Validate selected public scientific functions and run only their modules' examples."""

import inspect
import tomllib
from collections.abc import Callable
from importlib import import_module
from pathlib import Path
from types import ModuleType
from typing import Any, cast

import pytest

CHECKS = frozenset({"PR01", "PR02", "PR03", "RT01", "RT03"})


def public_functions(module: ModuleType) -> dict[str, Callable[..., Any]]:
    """Exclude imported helpers, private functions and aliases of the same function."""
    return {
        function.__name__: function
        for name, function in inspect.getmembers(module, inspect.isfunction)
        if not name.startswith("_") and function.__module__ == module.__name__
    }


def findings(function: Callable[..., Any], errors: list[tuple[str, str]]) -> list[str]:
    """Require a Returns section unless the API explicitly returns None."""
    checks = CHECKS
    if inspect.signature(function).return_annotation in (None, type(None), "None"):
        checks = checks - {"RT01"}
    return [f"{code} {message}" for code, message in errors if code in checks]


def main() -> int:
    """Check the current owner's manifest against its importable implementation."""
    from numpydoc.validate import validate  # pyright: ignore[reportMissingTypeStubs, reportUnknownVariableType]

    metadata = tomllib.loads(Path("pyproject.toml").read_text(encoding="utf-8"))
    modules: list[str] = metadata["tool"]["scientific-docstrings"]["modules"]
    if not modules or len(set(modules)) != len(modules):
        msg = "Expected a nonempty list of distinct scientific modules"
        raise ValueError(msg)
    failures = 0
    for name in modules:
        functions = public_functions(import_module(name))
        if not functions:
            msg = f"No public functions defined in {name}"
            raise ValueError(msg)
        passed = 0
        for key, function in functions.items():
            target = f"{name}.{key}"
            errors = cast("list[tuple[str, str]]", validate(target)["errors"])
            problems = findings(function, errors)
            if problems:
                failures += 1
                print(target, *problems, sep="\n  ")
            else:
                passed += 1
        print(f"{name}  {passed}/{len(functions)} public function contracts passed")
    examples = pytest.main(["-q", "--doctest-modules", "--pyargs", *modules])
    return 1 if failures else int(examples)


if __name__ == "__main__":
    raise SystemExit(main())
