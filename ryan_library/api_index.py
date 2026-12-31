"""Discover documented Python exports from installed specialist wheels without importing them."""

from __future__ import annotations

import ast
import re
from copy import copy
from dataclasses import dataclass
from functools import cache
from importlib.metadata import Distribution, PackageNotFoundError, distribution
from pathlib import Path

from .capabilities import PROVIDER_ROOTS

# FFA supports the CLI. Ryan Tools exposes many legacy module forwarders.
_PACKAGES = {name: root for name, root in PROVIDER_ROOTS.items() if name not in {"ffa-toolkit", "ryan-tools"}}
_MAX_FILES = 512
_MAX_SOURCE_BYTES = 512 * 1024
_MAX_PACKAGE_BYTES = 8 * 1024 * 1024
_MAX_EXPORTS = 2048
_MAX_NAME = 256
_MAX_DOCSTRING = 4096
_MAX_SIGNATURE = 512
_MAX_SUMMARY = 240
_MAX_QUERY = 200
_MAX_LIMIT = 25

_Definition = ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef
_Bindings = dict[str, _Definition | tuple[str, str]]


@dataclass(frozen=True)
class _Export:
    name: str
    package: str
    version: str
    kind: str
    signature: str | None
    docstring: str

    def summary(self) -> dict[str, object]:
        return {
            "name": self.name,
            "package": self.package,
            "version": self.version,
            "kind": self.kind,
            "signature": self.signature,
            "summary": _shorten(" ".join(self.docstring.split("\n\n", maxsplit=1)[0].split()), _MAX_SUMMARY),
        }


@dataclass(frozen=True)
class _Module:
    bindings: _Bindings
    public: tuple[str, ...]


def _shorten(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def _public_name(name: str) -> bool:
    return name.isidentifier() and not name.startswith("_")


def _read_sources(dist: Distribution, root: str) -> dict[str, tuple[ast.Module, bool]]:
    # Follow symlinks for containment checks. Only regular, manifest-listed source
    # files physically within the wheel's own package directory may be opened.
    base = Path(str(dist.locate_file(""))).resolve(strict=True)
    package_root = base / root
    if package_root.resolve(strict=True) != package_root:
        return {}

    remaining = _MAX_PACKAGE_BYTES
    modules: dict[str, tuple[ast.Module, bool]] = {}
    files = (path for path in dist.files or () if path.parts[:1] == (root,) and path.suffix == ".py")
    for count, member in enumerate(files):
        allowance = min(_MAX_SOURCE_BYTES + 1, remaining)
        if count == _MAX_FILES or allowance == 0:
            break
        is_package = member.stem == "__init__"
        parts = member.parts[:-1] if is_package else (*member.parts[:-1], member.stem)
        if not all(part.isidentifier() for part in parts):
            continue
        module = ".".join(parts)
        if len(module) >= _MAX_NAME or module in modules:
            continue
        try:
            path = Path(str(dist.locate_file(member))).resolve(strict=True)
            if path != package_root.joinpath(*member.parts[1:]) or not path.is_file():
                continue
            with path.open("rb") as stream:
                data = stream.read(allowance)
            remaining -= len(data)
            if len(data) < allowance:
                modules[module] = (ast.parse(data), is_package)
        except (OSError, RuntimeError, ValueError, SyntaxError, LookupError):
            continue
    return modules


def _import_module(name: str, is_package: bool, node: ast.ImportFrom) -> str:
    if node.level == 0:
        return node.module or ""
    parts = name.split(".")
    keep = len(parts) - node.level + int(is_package)
    if keep < 1:
        return ""
    return ".".join((*parts[:keep], *([node.module] if node.module else [])))


def _literal_exports(value: ast.expr | None) -> tuple[str, ...]:
    if not isinstance(value, (ast.List, ast.Tuple)):
        return ()
    return tuple(item.value for item in value.elts if isinstance(item, ast.Constant) and isinstance(item.value, str))


def _bind_assignment(module: str, bindings: _Bindings, node: ast.Assign | ast.AnnAssign) -> tuple[str, ...] | None:
    exports = None
    targets = node.targets if isinstance(node, ast.Assign) else [node.target]
    for target in targets:
        if not isinstance(target, ast.Name):
            continue
        value = node.value
        if target.id == "__all__":
            exports = _literal_exports(value)
        elif isinstance(value, ast.Name):
            bindings[target.id] = (module, value.id)
        elif value is not None:
            bindings.pop(target.id, None)
    return exports


def _module(name: str, tree: ast.Module, is_package: bool) -> _Module:
    bindings: _Bindings = {}
    exports: tuple[str, ...] | None = None
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            bindings[node.name] = node
        elif isinstance(node, ast.ImportFrom):
            origin = _import_module(name, is_package, node)
            for alias in node.names:
                bindings[alias.asname or alias.name] = (origin, alias.name)
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            declared = _bind_assignment(name, bindings, node)
            if declared is not None:
                exports = declared
        elif isinstance(node, ast.Import):
            for alias in node.names:
                bindings.pop(alias.asname or alias.name.partition(".")[0], None)
    if exports is None:
        exports = tuple(symbol for symbol, binding in bindings.items() if not isinstance(binding, tuple))
    return _Module(bindings, tuple(dict.fromkeys(symbol for symbol in exports if _public_name(symbol))))


def _definition(modules: dict[str, _Module], module: str, symbol: str) -> _Definition | None:
    seen: set[tuple[str, str]] = set()
    key = (module, symbol)
    while key not in seen and len(seen) < 32:
        origin, name = key
        if origin not in modules:
            break
        binding = modules[origin].bindings.get(name)
        if not isinstance(binding, tuple):
            return binding
        seen.add(key)
        key = binding
    return None


def _signature(node: _Definition) -> str | None:
    if isinstance(node, ast.ClassDef):
        methods = {item.name: item for item in node.body if isinstance(item, ast.FunctionDef)}
        constructor = methods.get("__init__") or methods.get("__new__")
        if constructor is None:
            return None
        args = copy(constructor.args)
        positional = args.posonlyargs + args.args
        if positional and len(args.defaults) == len(positional):
            args.defaults = args.defaults[1:]
        if args.posonlyargs:
            args.posonlyargs = args.posonlyargs[1:]
        else:
            args.args = args.args[1:]
        annotation = None
    else:
        args = node.args
        annotation = node.returns
    try:
        result = f"({ast.unparse(args)})"
        if annotation is not None:
            result += f" -> {ast.unparse(annotation)}"
    except RecursionError:
        return None
    return _shorten(result, _MAX_SIGNATURE)


def _package_exports(package: str, root: str) -> list[_Export]:
    try:
        dist = distribution(package)
        if dist.read_text("WHEEL") is None:
            return []
        version = _shorten(dist.version, 64)
        sources = _read_sources(dist, root)
    except (PackageNotFoundError, OSError, RuntimeError, ValueError):
        return []

    modules = {name: _module(name, tree, is_package) for name, (tree, is_package) in sources.items()}
    result: list[_Export] = []
    for module, info in sorted(modules.items()):
        if not all(_public_name(part) for part in module.split(".")):
            continue
        for name in info.public:
            qualified = f"{module}.{name}"
            if len(qualified) > _MAX_NAME:
                continue
            node = _definition(modules, module, name)
            docstring = ast.get_docstring(node) if node is not None else None
            if node is not None and docstring:
                kind = "class" if isinstance(node, ast.ClassDef) else "function"
                result.append(
                    _Export(qualified, package, version, kind, _signature(node), _shorten(docstring, _MAX_DOCSTRING))
                )
                if len(result) == _MAX_EXPORTS:
                    return result
    return result


@cache
def _index() -> dict[str, _Export]:
    return {entry.name: entry for package, root in _PACKAGES.items() for entry in _package_exports(package, root)}


def _words(value: str) -> set[str]:
    split = re.sub(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", " ", value)
    return set(re.findall(r"[^\W_]+", split.casefold()))


def _rank(entry: _Export, query: str, terms: set[str]) -> int | None:
    symbol = entry.name.rpartition(".")[2]
    if entry.name.casefold() == query:
        return 0
    if symbol.casefold() == query:
        return 1
    if terms <= _words(symbol):
        return 2
    module_terms = _words(f"{entry.name} {entry.package}")
    if terms <= module_terms:
        return 3
    if terms <= module_terms | _words(entry.docstring):
        return 4
    return None


def _search_terms(query: str) -> set[str]:
    # Treat an example magnitude as a value only in an explicit conversion request.
    # Keep numbers in identifiers and all unrecognised engineering qualifiers.
    request = re.sub(r"^convert\s+[+-]?\d+(?:\.\d+)?\s+", "", query.strip(), flags=re.IGNORECASE)
    request = re.sub(r"\brectangular channel\b", "rectangular", request, flags=re.IGNORECASE)
    return _words(request) - {"calculate", "for", "a", "an", "the", "simple", "to"}


def _matches(query: str, terms: set[str]) -> list[tuple[int, str, _Export]]:
    return [
        (rank, name, entry)
        for name, entry in _index().items()
        if (rank := _rank(entry, query.strip().casefold(), terms)) is not None
    ]


def search_api(query: str, limit: int = 10, offset: int = 0) -> dict[str, object]:
    """Search indexed Python functions and classes by qualified name or documentation."""
    if type(query) is not str or len(query) > _MAX_QUERY or not (terms := _words(query)):
        return {"error": f"Use a query of at most {_MAX_QUERY} characters containing a word or number."}
    if type(limit) is not int or not 1 <= limit <= _MAX_LIMIT:
        return {"error": f"Use an integer limit from 1 to {_MAX_LIMIT}."}
    if type(offset) is not int or offset < 0:
        return {"error": "Use a nonnegative integer offset."}

    ranked = _matches(query, terms)
    omitted: list[str] = []
    if not ranked:
        focused = _search_terms(query)
        if len(focused) >= 2 and focused < terms:
            ranked = _matches(query, focused)
            omitted = sorted(terms - focused)
    ranked.sort(key=lambda item: (item[0], item[1].count("."), item[1]))
    end = offset + limit
    return {
        "query": query,
        "omitted_terms": omitted,
        "limit": limit,
        "offset": offset,
        "matches": [entry.summary() for _, _, entry in ranked[offset:end]],
        "total": len(ranked),
        "next_offset": end if end < len(ranked) else None,
    }


def describe_api(name: str) -> dict[str, object]:
    """Return the indexed signature and documentation for an exact qualified name."""
    if type(name) is not str or len(name) > _MAX_NAME or not all(_public_name(part) for part in name.split(".")):
        return {"error": "Use a qualified Python name from API search."}
    entry = _index().get(name)
    if entry is None:
        return {"error": "Unknown documented Python export. Search installed APIs first."}
    return {**entry.summary(), "docstring": entry.docstring}
