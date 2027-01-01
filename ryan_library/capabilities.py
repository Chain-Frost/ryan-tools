"""Read bounded engineering contracts from installed specialist wheels without importing their code."""

from __future__ import annotations

import json
import re
from collections import Counter
from importlib.metadata import PackageNotFoundError, distribution
from pathlib import Path
from typing import Any, cast

_PACKAGES = ("ryan-core", "ryan-crossings", "ryan-hydrology", "ryan-spatial", "ryan-tuflow", "ryan-tools")
_APPLICATIONS = {
    "ffa-toolkit": "ffa_toolkit",
    "pmp-toolkit": "pmp_toolkit",
    "pyrorb": "pyrorb",
    "pyromb": "pyromb",
    "ryan-culverts": "culvert_solver",
    "run-hy8": "run_hy8",
}
PROVIDER_ROOTS = {
    **{name: name.replace("-", "_") for name in _PACKAGES},
    "ryan-tools": "ryan_library",
    **_APPLICATIONS,
}
_LEGACY_WITHOUT_CATALOGUE = {"ryan-culverts", "run-hy8"}
_TEXT = ("id", "module", "function", "title", "limits", "example", "expected")
_FIELDS = (*_TEXT, "keywords", "inputs", "result", "requires", "native")
_EVIDENCE_AXES = ("source_reference", "numerical_regression", "independent_comparison", "native_comparison")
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


def _qualification(value: object) -> dict[str, _Record] | None:
    """Normalize publisher declarations, requiring bounded claims and evidence references."""
    if not isinstance(value, dict):
        return None
    entries = cast("dict[str, object]", value)
    if entries.keys() - set(_EVIDENCE_AXES):
        return None
    result: dict[str, _Record] = {}
    for axis in _EVIDENCE_AXES:
        entry = entries.get(axis, {"status": "unknown"})
        if not isinstance(entry, dict):
            return None
        fields = cast("dict[str, object]", entry)
        if fields.keys() - {"status", "scope", "references"}:
            return None
        status, scope, references = fields.get("status"), fields.get("scope"), fields.get("references", [])
        if status == "unknown" and scope is None and references == []:
            result[axis] = {"status": "unknown", "scope": None, "references": []}
        elif (
            status in ("supported", "not_supported", "not_applicable")
            and isinstance(scope, str)
            and scope.strip()
            and references
            and _strings(references)
        ):
            result[axis] = {"status": status, "scope": scope, "references": references}
        else:
            return None
    return result


def _capability(entry: _Record, package: str, version: str) -> _Record:
    row = {key: entry[key] for key in _FIELDS}
    composed = package == "ryan-tools" or entry["id"] == "crossing.assess_scenario"
    row["scope"] = "recipe" if composed else entry.get("scope", "api")
    if package == "ryan-tools" and _mapping(entry.get("fixtures")):
        row["fixtures"] = entry["fixtures"]
    qualification = _qualification(entry.get("qualification", {}))
    if qualification is None:
        row["qualification_warning"] = "Invalid published qualification metadata. Evidence status is unknown."
        qualification = _qualification({})
    return {**row, "qualification": qualification, "package": package, "version": version}


def _read(package: str) -> tuple[_Record, list[_Record]]:
    info: _Record = {"package": package, "version": None, "count": 0}
    root = PROVIDER_ROOTS[package]
    roots = (root, "ryan_hydrology", "ryan_crossings", "pyrorb", "pmp_toolkit") if package == "ryan-tools" else (root,)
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
        if package in _LEGACY_WITHOUT_CATALOGUE:
            info["status"] = "no_catalogue"
        else:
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
        rows.append(_capability(cast("_Record", value), package, dist.version))
    info["count"] = len(rows)
    return info, rows


def _version_warnings(requirements: list[str], versions: dict[str, str]) -> list[str]:
    """Check explicit provider constraints only, leaving free-form prerequisites for review."""
    constrained = [item for item in requirements if re.match(r"^[A-Za-z0-9_.-]+\s*[=<>!~]", item)]
    if not constrained:
        return []
    try:
        from packaging.requirements import InvalidRequirement, Requirement
        from packaging.version import InvalidVersion, Version
    except ImportError:
        return ["Version checks unavailable. Review the declared requirements."]
    warnings: list[str] = []
    for item in constrained:
        try:
            requirement = Requirement(item)
            installed = versions.get(requirement.name.lower())
            if requirement.marker or not installed:
                warnings.append(f"Check requirement separately: {item}.")
            elif Version(installed) not in requirement.specifier:
                warnings.append(f"Requires {item}. Found {installed}.")
        except (InvalidRequirement, InvalidVersion):
            warnings.append(f"Cannot verify requirement: {item}.")
    return warnings


def _catalogue() -> tuple[list[_Record], list[_Record], list[str]]:
    inventory: list[_Record] = []
    records: list[_Record] = []
    warnings: list[str] = []
    for package in PROVIDER_ROOTS:
        info, rows = _read(package)
        inventory.append(info)
        records.extend(rows)
        if "warning" in info:
            warnings.append(f"{package}: {info['warning']}")
    missing = {info["package"] for info in inventory if info.get("status") == "not_installed"}
    versions = {info["package"]: info["version"] for info in inventory if info["version"]}
    for row in records:
        required = {re.split(r"[\s\[=<>!~]", item, maxsplit=1)[0].lower() for item in row["requires"]}
        row["version_warnings"] = _version_warnings(row["requires"], versions)
        row["missing_packages"] = sorted(missing & required)
    counts = Counter(str(row["id"]) for row in records)
    warnings.extend(f"Ambiguous capability: {key}" for key, count in counts.items() if count > 1)
    return inventory, [row for row in records if counts[row["id"]] == 1], warnings


def list_packages() -> dict[str, object]:
    """List installed Ryan package versions, catalogue sizes and discovery warnings."""
    inventory, _, warnings = _catalogue()
    return {"packages": inventory, "warnings": warnings}


def _terms(text: str) -> set[str]:
    tokens = re.findall(r"[^\W_]+", text.casefold().replace("³", "3").replace("²", "2"))
    return {"minute" if word == "minutes" else word for word in tokens}


def _task_terms(query: str) -> set[str]:
    """Recognise task language without inferring a probability basis or converting a value."""
    text = query.casefold()
    text = re.sub(r"\b(?:\d+[ -]years?[ -])?return[ -]period\b", "ari", text)
    text = re.sub(r"\bfailed simulations?\b", "failed run", text)
    text = re.sub(r"\bsize (?:a |the )?culvert\b", "culvert sizing", text)
    words = _terms(text)
    if {"double", "counting", "climate", "change"} <= words:
        words.remove("change")
    return words - {"a", "an", "the", "calculate", "avoid", "for", "to"} or words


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
    original = _terms(query)
    words = _task_terms(query)
    if query.strip() and not words:
        return {"error": "Include a word or number in the query."}
    _, records, warnings = _catalogue()
    ranked: list[tuple[tuple[int, int, str], _Record]] = []
    summary = (
        "id",
        "title",
        "package",
        "version",
        "scope",
        "requires",
        "native",
        "missing_packages",
        "version_warnings",
    )
    for row in records:
        # Prefer literal metadata, then task synonyms, then incidental contract text.
        rank = _rank(row, original)
        if rank in (2, None) and words != original:
            task_rank = _rank(row, words)
            if task_rank is not None:
                rank = task_rank + 2 if task_rank < 2 else 4
            elif rank == 2:
                rank = 4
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
            keys = ("id", "package", "version", "scope", "limits", "missing_packages", "version_warnings", *fields)
            return {key: row[key] for key in keys if key in row}
    return {"error": "Unknown or ambiguous capability. Search installed capabilities first.", "warnings": warnings}


def describe_capability(capability_id: str) -> dict[str, object]:
    """Read inputs and results. For recipe scope the import is one component of the full example."""
    return _lookup(
        capability_id,
        (
            "title",
            "module",
            "function",
            "inputs",
            "result",
            "requires",
            "native",
            "qualification",
            "qualification_warning",
        ),
    )


def get_example(capability_id: str) -> dict[str, object]:
    """Read a synthetic Python example and expected output as text. Review before running separately."""
    return _lookup(capability_id, ("example", "expected", "requires", "native", "fixtures"))


def describe_result(capability_id: str) -> dict[str, object]:
    """Explain returned fields, engineering units and limitations for an installed calculation."""
    return _lookup(capability_id, ("result", "qualification", "qualification_warning"))
