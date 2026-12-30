"""Regenerate or check legacy forwarding modules, typed re-exports and their API manifest."""

from __future__ import annotations

import argparse
import ast
import csv
import sys
from dataclasses import dataclass
from importlib.util import resolve_name
from pathlib import Path

CHECK = True
CONSUMER_ROOT = Path(__file__).absolute().parents[2]
SOURCES_ROOT: Path | None = None  # Defaults to the consumer's parent directory.
TOOL_DIRECTORY = Path("repo-scripts/migration")
LINE_LENGTH = 120
OWNER_PACKAGES = {
    "ryan_core": "core",
    "ryan_crossings": "crossings",
    "ryan_hydrology": "hydrology",
    "ryan_spatial": "spatial",
    "ryan_tuflow": "tuflow",
}


@dataclass(frozen=True)
class Mapping:
    """Declared source module and legacy forwarding policy."""

    legacy: Path
    target: str
    mode: str
    exclusions: tuple[str, ...]


def read_mappings(path: Path) -> list[Mapping]:
    """Load and validate the forwarder inventory."""
    mappings: list[Mapping] = []
    seen: set[Path] = set()
    with path.open(encoding="utf-8", newline="") as stream:
        rows = csv.reader(stream, delimiter="\t")
        if next(rows, None) != ["legacy_path", "target_module", "forwarding", "typing_exclusions"]:
            msg = f"Invalid mapping header in {path}"
            raise ValueError(msg)
        for row_number, row in enumerate(rows, start=2):
            if len(row) != 4:
                msg = f"Expected four fields in {path}:{row_number}"
                raise ValueError(msg)
            legacy, target, mode, omitted = row
            legacy_parts = legacy.removesuffix(".py").split("/")
            target_parts = target.split(".")
            if (
                not legacy.endswith(".py")
                or len(legacy_parts) < 2
                or legacy_parts[0] != "ryan_library"
                or not all(part.isidentifier() for part in legacy_parts)
                or len(target_parts) < 2
                or target_parts[0] not in OWNER_PACKAGES
                or not all(part.isidentifier() for part in target_parts)
            ):
                msg = f"Invalid legacy path or source module in {path}:{row_number}"
                raise ValueError(msg)
            legacy_path = Path(legacy)
            if legacy_path in seen or mode not in {"module", "shared", "package"}:
                msg = f"Duplicate legacy path or invalid forwarding policy in {path}:{row_number}"
                raise ValueError(msg)
            if (mode == "package") != (legacy_path.name == "__init__.py"):
                msg = f"Package forwarding policy disagrees with legacy path in {path}:{row_number}"
                raise ValueError(msg)
            seen.add(legacy_path)
            mappings.append(Mapping(legacy_path, target, mode, tuple(omitted.split(",")) if omitted else ()))
    if not mappings:
        msg = f"No compatibility mappings in {path}"
        raise ValueError(msg)
    return sorted(mappings, key=lambda entry: entry.legacy.as_posix())


def declared_names(statement: ast.stmt) -> list[str]:
    """Collect bindings explicitly declared by a direct module statement."""
    if isinstance(statement, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        return [statement.name]
    if isinstance(statement, ast.Import):
        return [entry.asname or entry.name.partition(".")[0] for entry in statement.names]
    if isinstance(statement, ast.ImportFrom) and statement.module != "__future__":
        return [entry.asname or entry.name for entry in statement.names]
    if isinstance(statement, ast.Assign):
        return [node.id for node in statement.targets if isinstance(node, ast.Name)]
    if isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name):
        return [statement.target.id]
    return []


def module_exports(source: Path, exclusions: tuple[str, ...]) -> tuple[list[str], list[str] | None]:
    """Read the migrated typed exports and any literal star-import contract without importing it."""
    tree = ast.parse(source.read_text(encoding="utf-8-sig"), filename=str(source))
    # A qualified exclusion applies only to an incidental relative import.
    # Plain exclusions must still name an existing binding in every version.
    required = {name for name in exclusions if "." not in name}
    public: set[str] = set()
    star: list[str] | None = None
    for statement in tree.body:
        names = declared_names(statement)
        if "*" in names:
            msg = f"Cannot enumerate wildcard import in {source}:{statement.lineno}"
            raise ValueError(msg)
        if (
            isinstance(statement, ast.ImportFrom)
            and statement.level
            and statement.module
            and statement.module.startswith("_")
        ):
            names = [
                entry.asname or entry.name
                for entry in statement.names
                if entry.asname or f"{statement.module}.{entry.name}" not in exclusions
            ]
        public.update(name for name in names if not name.startswith("_"))
        if "__all__" in names and isinstance(statement, (ast.Assign, ast.AnnAssign)):
            value = statement.value
            if not isinstance(value, (ast.List, ast.Tuple)) or any(
                not isinstance(item, ast.Constant) or not isinstance(item.value, str) for item in value.elts
            ):
                msg = f"Expected a literal list or tuple for __all__ in {source}:{statement.lineno}"
                raise ValueError(msg)
            star = [item.value for item in value.elts if isinstance(item, ast.Constant) and isinstance(item.value, str)]
    if unknown := (required | set(star or [])) - public:
        msg = f"Undeclared exports or exclusions in {source}: {', '.join(sorted(unknown))}"
        raise ValueError(msg)
    return sorted(public.difference(required)), star


def typed_imports(entry: Mapping, source: Path, names: list[str]) -> str:
    """Expose incidental public imports directly from their defining modules."""
    # PEP 561 packages do not implicitly re-export the names they import.
    package = entry.target if entry.mode == "package" else entry.target.rpartition(".")[0]
    bindings = {name: (entry.target, name) for name in names}
    for node in ast.parse(source.read_text(encoding="utf-8-sig")).body:
        if isinstance(node, ast.ImportFrom) and node.module != "__future__":
            origin = resolve_name("." * node.level + (node.module or ""), package)
            for alias in node.names:
                if (key := alias.asname or alias.name) in bindings:
                    bindings[key] = (origin, alias.name)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if (key := alias.asname or alias.name.partition(".")[0]) in bindings:
                    bindings[key] = ("", alias.name if alias.asname else key)
        else:
            for name in declared_names(node):
                if name in bindings:
                    bindings[name] = (entry.target, name)
    return render_imports(bindings)


def render_imports(bindings: dict[str, tuple[str, str]]) -> str:
    """Use explicit aliases for PEP 561, including renamed imports such as pandas as pd."""
    aliases: list[str] = []
    sections: dict[int, list[tuple[tuple[bool, str, int, str], str]]] = {}
    for alias_name, (module, name) in bindings.items():
        root = (module or name).partition(".")[0]
        group = 0 if root in sys.stdlib_module_names else 1
        rank = 0 if name.isupper() else 1 if name[0].isupper() else 2
        order = (bool(module), (module or name).casefold(), rank, name.casefold())
        prefix = f"from {module} import" if module else "import"
        local_name = alias_name
        if name != alias_name:
            local_name = "_ElementTree" if alias_name == "ET" else f"_{alias_name}"
            aliases.append(f"{alias_name} = {local_name}\n")
        spec = f"{name} as {local_name}"
        line = f"{prefix} {spec}"
        if len(line) > LINE_LENGTH and module:
            line = f"{prefix} (\n    {spec},\n)"
        # These aliases must be private in a stub so the assignment re-exports the public spelling.
        if (module or name) in {"numpy", "numpy.typing", "pandas", "pyarrow", "xml.etree"} and name != alias_name:
            line += "  # noqa: ICN001 - private binding for explicit re-export"
        if module == "osgeo":
            line += "  # pyright: ignore[reportMissingTypeStubs]  # Native GDAL bindings"
        sections.setdefault(group, []).append((order, line))
    imports = "\n".join("".join(line + "\n" for _, line in sorted(sections[k])) for k in sorted(sections))
    return imports + ("\n" + "".join(aliases) if aliases else "")


def runtime_source(entry: Mapping, imports: str) -> str:
    """Render a module-object forwarder or an initializer that retains its legacy package path."""
    if entry.mode == "package":
        return imports
    purpose = "Preserve the legacy module and its object identities."
    if entry.mode == "shared":
        purpose = "Preserve shared module state for both imports."
    return (
        f'"""{purpose}"""\n\n'
        "import sys\n"
        "from importlib import import_module\n\n"
        f'sys.modules[__name__] = import_module("{entry.target}")\n'
    )


def expected_files(consumer: Path, sources: Path, *, owner_root: Path | None = None) -> dict[Path, str]:
    """Build all outputs or the read-only subset belonging to a candidate package."""
    outputs: dict[Path, str] = {}
    manifest = ["legacy_module\ttarget_module\ttyped_exports\texplicit_runtime_all"]
    for entry in read_mappings(consumer / TOOL_DIRECTORY / "compatibility-map.tsv"):
        namespace, *parts = entry.target.split(".")
        if owner_root is not None and namespace != owner_root.name:
            continue
        package = owner_root if owner_root is not None else sources / OWNER_PACKAGES[namespace] / "src" / namespace
        source = package / Path(*parts)
        source = source / "__init__.py" if entry.mode == "package" else source.with_suffix(".py")
        names, star = module_exports(source, entry.exclusions)
        imports = typed_imports(entry, source, names)
        if entry.mode == "package" and (entry.exclusions or star is not None):
            msg = f"Package forwarding requires a separate runtime export policy for {source}"
            raise ValueError(msg)
        outputs[entry.legacy] = runtime_source(entry, imports)
        outputs[entry.legacy.with_suffix(".pyi")] = imports
        legacy = ".".join(entry.legacy.with_suffix("").parts).removesuffix(".__init__")
        explicit_all = "-" if star is None else ",".join(star)
        manifest.append(f"{legacy}\t{entry.target}\t{','.join(names)}\t{explicit_all}")
    outputs[TOOL_DIRECTORY / "public-api.tsv"] = "\n".join(manifest) + "\n"
    return outputs


def check_owner(consumer: Path, owner_root: Path) -> int:
    """Compare one specialist against its existing forwarders, stubs and manifest rows."""
    if owner_root.name not in OWNER_PACKAGES or not owner_root.is_dir():
        msg = f"Expected an existing specialist package directory, got {owner_root}"
        raise ValueError(msg)
    outputs = expected_files(consumer, consumer.parent, owner_root=owner_root)
    if len(outputs) == 1:
        msg = f"No compatibility mappings for {owner_root.name}"
        raise ValueError(msg)
    manifest = TOOL_DIRECTORY / "public-api.tsv"
    header, *rows = (consumer / manifest).read_text(encoding="utf-8").splitlines()
    selected = [row for row in rows if row.partition("\t")[2].startswith(f"{owner_root.name}.")]
    actual = "\n".join([header, *selected]) + "\n"
    return compare_outputs(consumer, outputs, write=False, scoped_manifest=actual)


def reconcile(consumer: Path, outputs: dict[Path, str], *, write: bool) -> int:
    """Detect generated file drift or update the declared generated files."""
    unmapped = sorted(
        path.relative_to(consumer)
        for path in (consumer / "ryan_library").rglob("*.pyi")
        if path.relative_to(consumer) not in outputs
    )
    if unmapped:
        for path in unmapped:
            print(f"Undeclared compatibility stub: {path.as_posix()}", file=sys.stderr)
        return 1
    return compare_outputs(consumer, outputs, write=write)


def compare_outputs(
    consumer: Path, outputs: dict[Path, str], *, write: bool, scoped_manifest: str | None = None
) -> int:
    """Report drift in the selected outputs. Only a full generation can write files."""
    if write and scoped_manifest is not None:
        msg = "Cannot write partial compatibility outputs"
        raise ValueError(msg)
    changed = 0
    for relative, expected in outputs.items():
        path = consumer / relative
        actual = path.read_text(encoding="utf-8") if path.exists() else None
        if scoped_manifest is not None and relative == TOOL_DIRECTORY / "public-api.tsv":
            actual = scoped_manifest
        if actual == expected:
            continue
        changed += 1
        if write:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(expected, encoding="utf-8", newline="\n")
            print(f"Updated {relative.as_posix()}")
        else:
            print(f"{'Missing' if actual is None else 'Drift in'} {relative.as_posix()}", file=sys.stderr)
    if changed and not write:
        print("Review the source changes before regenerating with --write.", file=sys.stderr)
        return 1
    modules = (len(outputs) - 1) // 2
    print(f"Verified {modules} compatibility modules and their public API manifest ({changed} updated).")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Select the checkouts and reconcile the generated files."""
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true", dest="check", help="report drift without writing (default)")
    mode.add_argument("--write", action="store_false", dest="check", help="update the declared generated files")
    parser.set_defaults(check=CHECK)
    parser.add_argument("--consumer-root", type=Path, default=CONSUMER_ROOT, help="consumer checkout")
    parser.add_argument("--sources-root", type=Path, default=SOURCES_ROOT, help="directory containing source checkouts")
    parser.add_argument("--owner-root", type=Path, help="check one candidate package, for example src/ryan_core")
    args = parser.parse_args(argv)
    if args.owner_root is not None and (not args.check or args.sources_root is not None):
        parser.error("--owner-root is read-only and cannot be combined with --write or --sources-root")
    consumer: Path = args.consumer_root.absolute()
    sources = consumer.parent if args.sources_root is None else args.sources_root.absolute()
    try:
        if args.owner_root is not None:
            return check_owner(consumer, Path(args.owner_root).absolute())
        return reconcile(consumer, expected_files(consumer, sources), write=not args.check)
    except (OSError, SyntaxError, ValueError) as error:
        print(f"Cannot generate compatibility files: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
