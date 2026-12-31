"""Read bounded engineering contracts from installed specialist wheels without importing their code."""

from __future__ import annotations

import json
import re
from collections import Counter
from importlib.metadata import PackageNotFoundError, distribution
from pathlib import Path
from typing import Any, cast

_PACKAGES = ("ryan-core", "ryan-crossings", "ryan-hydrology", "ryan-spatial", "ryan-tuflow", "ryan-tools")
_APPLICATIONS = {"ffa-toolkit": "ffa_methods", "pmp-toolkit": "pmp_toolkit", "pyrorb": "pyrorb", "pyromb": "pyromb"}
_TEXT = ("id", "module", "function", "title", "limits", "example", "expected")
_FIELDS = (*_TEXT, "keywords", "inputs", "result", "requires", "native")
_Record = dict[str, Any]


def _strings(value: object) -> bool:
    return isinstance(value, list) and all(
        isinstance(item, str) and item.strip() for item in cast("list[object]", value)
    )


def _mapping(value: object) -> bool:
    if not isinstance(value, dict) or not value:
        return False
    return all(isinstance(item, str) and item.strip() for item in cast("dict[str, object]", value).values())


def _valid(row: _Record, roots: tuple[str, ...]) -> bool:
    return (
        all(isinstance(row.get(key), str) and row[key].strip() for key in _TEXT)
        and re.fullmatch(r"[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)+", row["id"]) is not None
        and str(row["module"]).split(".")[0] in roots
        and all(part.isidentifier() for part in str(row["module"]).split("."))
        and row["function"].isidentifier()
        and row.get("scope", "api") in ("api", "recipe")
        and isinstance(row.get("native"), bool)
        and _strings(row.get("keywords"))
        and _strings(row.get("requires"))
        and _mapping(row.get("inputs"))
        and _mapping(row.get("result"))
    )


def _read(package: str) -> tuple[_Record, list[_Record]]:
    info: _Record = {"package": package, "version": None, "count": 0}
    root = "ryan_library" if package == "ryan-tools" else _APPLICATIONS.get(package, package.replace("-", "_"))
    roots = (root, "ryan_hydrology", "pyrorb") if package == "ryan-tools" else (root,)
    try:
        dist = distribution(package)
        info["version"] = dist.version
        path = Path(str(dist.locate_file(f"{root}/capabilities.json")))
        with path.open("rb") as stream:
            data = stream.read(262_145)
        if len(data) > 262_144:
            info["warning"] = "Catalogue exceeds 256 KiB."
            return info, []
        payload: object = json.loads(data)
    except PackageNotFoundError:
        if package in _APPLICATIONS:
            info["status"] = "not_installed"
        else:
            info["warning"] = "Package is not installed."
        return info, []
    except FileNotFoundError:
        info["warning"] = "No catalogue in this installation. Check the installed wheel version."
        return info, []
    except (OSError, ValueError, RecursionError):
        info["warning"] = "Unreadable catalogue."
        return info, []
    if not isinstance(payload, list) or not payload:
        info["warning"] = "Expected a non-empty catalogue."
        return info, []
    rows: list[_Record] = []
    for value in cast("list[object]", payload):
        if not isinstance(value, dict) or not _valid(cast("_Record", value), roots):
            info["warning"] = "Invalid capability metadata."
            return info, []
        entry = cast("_Record", value)
        row = {key: entry[key] for key in _FIELDS}
        composed = package == "ryan-tools" or entry["id"] == "crossing.assess_scenario"
        row["scope"] = "recipe" if composed else entry.get("scope", "api")
        if package == "ryan-tools" and _mapping(entry.get("fixtures")):
            row["fixtures"] = entry["fixtures"]
        rows.append({**row, "package": package, "version": dist.version})
    info["count"] = len(rows)
    return info, rows


def _catalogue() -> tuple[list[_Record], list[_Record], list[str]]:
    inventory: list[_Record] = []
    records: list[_Record] = []
    warnings: list[str] = []
    for package in (*_PACKAGES, *_APPLICATIONS):
        info, rows = _read(package)
        inventory.append(info)
        records.extend(rows)
        if "warning" in info:
            warnings.append(f"{package}: {info['warning']}")
    missing = {info["package"] for info in inventory if info.get("status") == "not_installed"}
    for row in records:
        required = {item.partition("[")[0].partition(" ")[0] for item in row["requires"]}
        row["missing_packages"] = sorted(missing & required)
    counts = Counter(str(row["id"]) for row in records)
    warnings.extend(f"Ambiguous capability: {key}" for key, count in counts.items() if count > 1)
    return inventory, [row for row in records if counts[row["id"]] == 1], warnings


def list_packages() -> dict[str, object]:
    """List installed Ryan package versions, catalogue sizes and discovery warnings."""
    inventory, _, warnings = _catalogue()
    return {"packages": inventory, "warnings": warnings}


def _terms(text: str) -> set[str]:
    tokens = re.findall(r"[^\W_]+", text.casefold())
    return {"minute" if word == "minutes" else word for word in tokens}


def _rank(row: _Record, words: set[str]) -> int | None:
    """Prefer direct metadata hits and use documented inputs and results for detailed prompts."""
    if words and any(_terms(keyword) == words for keyword in row["keywords"]):
        return 0
    title = _terms(row["title"])
    primary = title | _terms(" ".join((row["id"], row["package"], row["function"], *row["keywords"])))
    if words <= primary:
        return 1
    # Keep numerical tokens and units. Never search executable example text.
    significant = words - {"a", "an", "the", "with", "compare", "identify", "extract", "check"}
    if not significant or not significant & primary:
        return None
    contract = " ".join((row["expected"], *row["inputs"].values(), *row["result"].values()))
    return 2 if significant <= primary | _terms(contract) else None


def search_capabilities(query: str = "", limit: int = 10, offset: int = 0) -> dict[str, object]:
    """Find calculations using task keywords and documented inputs and results. Return up to 25 summaries without running code."""
    if type(limit) is not int or not 1 <= limit <= 25 or type(query) is not str or len(query) > 256:
        return {"error": "Use 1 to 25 results and at most 256 query characters."}
    if type(offset) is not int or offset < 0:
        return {"error": "Use a nonnegative integer offset."}
    words = _terms(query)
    if query.strip() and not words:
        return {"error": "Include a word or number in the query."}
    _, records, warnings = _catalogue()
    ranked: list[tuple[tuple[int, int, str], _Record]] = []
    summary = ("id", "title", "package", "version", "scope", "requires", "native", "missing_packages")
    for row in records:
        rank = _rank(row, words)
        if rank is not None:
            order = (-1 if row["id"] == query.casefold() else rank, len(_terms(row["title"]) - words), row["id"])
            ranked.append((order, {key: row[key] for key in summary}))
    matches = [item for _, item in sorted(ranked, key=lambda pair: pair[0])]
    end = offset + limit
    return {
        "matches": matches[offset:end],
        "total": len(matches),
        "next_offset": end if end < len(matches) else None,
        "warnings": warnings,
    }


def _lookup(capability_id: str, fields: tuple[str, ...]) -> dict[str, object]:
    _, records, warnings = _catalogue()
    for row in records:
        if row["id"] == capability_id:
            keys = ("id", "package", "version", "scope", "limits", "missing_packages", *fields)
            return {key: row[key] for key in keys if key in row}
    return {"error": "Unknown or ambiguous capability. Search installed capabilities first.", "warnings": warnings}


def describe_capability(capability_id: str) -> dict[str, object]:
    """Read inputs and results. For recipe scope the import is one component of the full example."""
    return _lookup(capability_id, ("title", "module", "function", "inputs", "result", "requires", "native"))


def get_example(capability_id: str) -> dict[str, object]:
    """Read a synthetic Python example and expected output as text. Review before running separately."""
    return _lookup(capability_id, ("example", "expected", "requires", "native", "fixtures"))


def describe_result(capability_id: str) -> dict[str, object]:
    """Explain returned fields, engineering units and limitations for an installed calculation."""
    return _lookup(capability_id, ("result",))
