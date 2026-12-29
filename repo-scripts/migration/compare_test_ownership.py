"""Inventory test definitions without importing either suite or executing fixtures.

Run with the consumer root as cwd and an owner checkout directory containing
core, crossings, hydrology, spatial and tuflow. A matching AST includes decorators
and literal parameter tables but cannot establish fixture or runtime parity.
"""

import ast
import csv
import sys
from collections import defaultdict
from pathlib import Path

OWNERS = ("core", "crossings", "hydrology", "spatial", "tuflow")


def inventory(root: Path) -> dict[str, dict[str, str]]:
    """Index every test location, preserving same-name definitions in other files."""
    tests: dict[str, dict[str, str]] = defaultdict(dict)
    for path in sorted((root / "tests").rglob("*.py")):
        relative = path.relative_to(root)
        if relative.parts[1] == "test_data" or not (path.match("test_*.py") or path.match("*_test.py")):
            continue
        module = ast.parse(path.read_bytes(), filename=str(path))
        for node in module.body:
            if isinstance(node, ast.ClassDef) and node.name.startswith("Test"):
                members: list[ast.stmt] = node.body
                prefix = f"{node.name}::"
            else:
                members = [node]
                prefix = ""
            for member in members:
                if isinstance(member, (ast.FunctionDef, ast.AsyncFunctionDef)) and member.name.startswith("test_"):
                    location = f"{relative.as_posix()}::{prefix}{member.name}"
                    if location in tests[member.name]:
                        message = f"Duplicate definition at {location}"
                        raise ValueError(message)
                    tests[member.name][location] = ast.dump(member)
    if not tests:
        message = f"No tests found under {root}"
        raise ValueError(message)
    return tests


def main(owners: Path, baseline: Path) -> None:
    """Report new overlaps separately from the existing migration backlog."""
    current = inventory(Path.cwd())
    previous = inventory(baseline)
    with Path("test-ownership.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(("owner", "consumer", "specialist", "same_function_ast", "new_consumer_location"))
        for owner in OWNERS:
            other = inventory(owners / owner)
            shared = sorted(current.keys() & other.keys())
            matched_files: dict[str, int] = defaultdict(int)
            matches = added = 0
            for name in shared:
                for source, body in sorted(current[name].items()):
                    new = source not in previous.get(name, {})
                    added += int(new)
                    if body in other[name].values():
                        matches += 1
                        matched_files[source.split("::", 1)[0]] += 1
                    for destination, candidate in sorted(other[name].items()):
                        writer.writerow((owner, source, destination, body == candidate, new))
            print(f"{owner} shared names={len(shared)} exact source definitions={matches} new locations={added}")
            for path, count in sorted(matched_files.items()):
                print(f"  {path} ({count})")
            if added:
                print(f"::warning::{added} new consumer test locations share names with {owner}. Review the CSV.")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
