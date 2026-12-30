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


def declared_method(target: str) -> Callable[..., Any]:
    """Resolve an explicitly selected local method without evaluating properties."""
    module_name, class_name, method_name = target.rsplit(".", 2)
    owner = vars(import_module(module_name))[class_name]
    if not inspect.isclass(owner) or owner.__module__ != module_name or method_name.startswith("_"):
        msg = f"Expected a public method on a locally defined class: {target}"
        raise ValueError(msg)
    # Look only in the defining class. Inherited methods belong to the base class.
    member = vars(owner).get(method_name)
    if isinstance(member, (staticmethod, classmethod)):
        member = getattr(owner, method_name)
    if not (inspect.isfunction(member) or inspect.ismethod(member)):
        msg = f"Expected a declared instance, class or static method: {target}"
        raise ValueError(msg)
    return member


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
    scope = metadata["tool"]["scientific-docstrings"]
    modules: list[str] = scope["modules"]
    methods: list[str] = scope.get("methods", [])
    if len(set(methods)) != len(methods):
        msg = "Duplicate scientific method"
        raise ValueError(msg)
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
    example_modules = dict.fromkeys(modules)
    failed_methods = 0
    for target in methods:
        method = declared_method(target)
        errors = cast("list[tuple[str, str]]", validate(target)["errors"])
        problems = findings(method, errors)
        if problems:
            failed_methods += 1
            print(target, *problems, sep="\n  ")
        example_modules[target.rsplit(".", 2)[0]] = None
    if methods:
        print(f"{len(methods) - failed_methods}/{len(methods)} selected methods passed")
    failures += failed_methods
    examples = pytest.main(["-q", "--doctest-modules", "--pyargs", *example_modules])
    return 1 if failures else int(examples)


if __name__ == "__main__":
    raise SystemExit(main())
