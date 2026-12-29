"""Check repository documentation links, paths and central-index coverage without entering submodules."""

from __future__ import annotations

import argparse
import re
import subprocess
import tomllib
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import unquote

from check_work_register import DEFAULT_REGISTER, check_register

REPO_ROOT: Path = Path(__file__).absolute().parents[1]
DOCUMENTATION_INDEX: Path = REPO_ROOT / "docs" / "README.md"
DEFAULT_DOCUMENTS: tuple[Path, ...] = (
    Path("README.md"),
    Path("docs/README.md"),
    Path("ryan-scripts/README.md"),
    Path("ryan-scripts/TUFLOW-python/README.md"),
    Path("ryan-scripts/gdal-python/README.md"),
    Path("ryan-scripts/gdal-bat/README.md"),
    Path("ryan_library/processors/tuflow/README.md"),
)
SUBMODULE_PATHS: tuple[str, ...] = (
    "excel-resources",
    "qgis-resources",
    "tests/test_data",
    "unsorted",
)
REPOSITORY_PREFIXES: tuple[str, ...] = (
    ".github/",
    ".vscode/",
    "docs/",
    "repo-scripts/",
    "ryan-scripts/",
    "ryan_library/",
    "tests/",
    "vendor/",
)
ROOT_FILENAMES: frozenset[str] = frozenset(
    {
        ".coveragerc",
        ".gitmodules",
        "AGENTS.md",
        "README.md",
        "pyproject.toml",
        "pytest.ini",
        "requirements.txt",
        "setup.py",
    }
)
FILE_SUFFIXES: frozenset[str] = frozenset({".bat", ".cmd", ".json", ".md", ".py", ".ps1", ".toml"})
MARKDOWN_LINK_RE: re.Pattern[str] = re.compile(r"\[[^\]]*\]\((?![<>])([^\s)]+)(?:\s+[^)]*)?\)")
FENCED_CODE_RE: re.Pattern[str] = re.compile(r"```.*?```", flags=re.DOTALL)
INLINE_CODE_RE: re.Pattern[str] = re.compile(r"(?<!`)`([^`\r\n]+)`(?!`)")
URI_SCHEME_RE: re.Pattern[str] = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*:")
WINDOWS_ABSOLUTE_RE: re.Pattern[str] = re.compile(r"^[A-Za-z]:[\\/]")


@dataclass(frozen=True)
class DocumentationIssue:
    """One unresolved local documentation reference."""

    document: Path
    kind: str
    reference: str


def _display_path(path: Path) -> str:
    """Return a repository-relative path when possible."""
    try:
        return path.relative_to(REPO_ROOT).as_posix()
    except ValueError:
        return str(path)


def _is_submodule_content(reference: str) -> bool:
    """Return whether a repository-relative reference enters a configured submodule."""
    normalized: str = reference.replace("\\", "/").removeprefix("./")
    return any(normalized.startswith(f"{submodule}/") for submodule in SUBMODULE_PATHS)


def _resolve_markdown_target(document: Path, reference: str) -> Path | None:
    """Resolve a local Markdown target, returning ``None`` for URLs and anchors."""
    decoded: str = unquote(reference.strip())
    if not decoded or decoded.startswith(("#", "//")):
        return None
    if URI_SCHEME_RE.match(decoded) or WINDOWS_ABSOLUTE_RE.match(decoded):
        return None

    path_text: str = decoded.partition("#")[0].replace("\\", "/")
    if not path_text:
        return None
    return (document.parent / path_text).resolve(strict=False)


def _inline_path_target(document: Path, reference: str) -> Path | None:
    """Resolve an inline-code token when it unambiguously names a repository path."""
    candidate: str = reference.strip().replace("\\", "/")
    if not candidate or WINDOWS_ABSOLUTE_RE.match(candidate):
        return None
    if any(character in candidate for character in "*{}<>[]=()\"'"):
        return None
    if candidate.startswith("--") or " " in candidate:
        return None

    normalized: str = candidate.removeprefix("./")
    if _is_submodule_content(normalized):
        return None
    if normalized in ROOT_FILENAMES or normalized.startswith(REPOSITORY_PREFIXES):
        return (REPO_ROOT / normalized).resolve(strict=False)
    if normalized.startswith("../"):
        return (document.parent / normalized).resolve(strict=False)
    if Path(normalized).suffix.lower() in FILE_SUFFIXES:
        return (document.parent / normalized).resolve(strict=False)
    return None


def _anchors(document: Path) -> set[str]:
    """Collect GitHub-style ATX headings and explicit HTML anchors outside code blocks."""
    prose = FENCED_CODE_RE.sub("", document.read_text(encoding="utf-8"))
    anchors = set(re.findall(r"""<(?:a|h[1-6])\s+(?:name|id)=["']([^"']+)["']""", prose, re.IGNORECASE))
    for heading in re.findall(r"^#{1,6}\s+(.+)$", prose, re.MULTILINE):
        label = re.sub(r"\[([^]]+)\]\([^)]+\)", r"\1", heading)
        slug = re.sub(r"[^\w -]", "", label.strip().lower()).replace(" ", "-")
        candidate = slug
        suffix = 0
        while candidate in anchors:
            suffix += 1
            candidate = f"{slug}-{suffix}"
        anchors.add(candidate)
    return anchors


def _check_front_page(document: Path, text: str) -> list[DocumentationIssue]:
    """Keep user installation and Python examples aligned with declared packages."""
    project = tomllib.loads((document.parent / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    issues: list[DocumentationIssue] = []
    name = re.escape(project.get("name", "ryan-tools"))
    for group in re.findall(rf"{name}\[([a-zA-Z0-9_,.-]+)\]", text):
        for extra in group.split(","):
            if extra not in project.get("optional-dependencies", {}):
                issues.append(DocumentationIssue(document, "package extra", extra))
    for link in re.findall(r"https://pypi.org/project/ryan-[\w-]+/\d[^)\s]*", text):
        issues.append(DocumentationIssue(document, "versioned installation link", link))
    for block in re.findall(r"```python\n(.*?)```", text, re.DOTALL):
        if re.search(r"\bmain_processing\b", block):
            issues.append(DocumentationIssue(document, "legacy API", "main_processing"))
    return issues


def check_specialist(root: Path) -> list[DocumentationIssue]:
    """Check a specialist checkout as data, without loading or running its examples."""
    readme = root / "README.md"
    text = readme.read_text(encoding="utf-8")
    issues = _check_front_page(readme, text)
    for page in (readme, *sorted((root / "docs").rglob("*.md"))):
        issues.extend(check_document(page, check_inline_paths=False))
    if "## Validation and related projects" not in text:
        issues.append(DocumentationIssue(readme, "section", "Validation and related projects"))
    return issues


def check_document(document: Path, *, check_inline_paths: bool = True) -> list[DocumentationIssue]:
    """Return unresolved local links and, optionally, unambiguous inline file references."""
    issues: list[DocumentationIssue] = []
    text: str = document.read_text(encoding="utf-8")

    if document == REPO_ROOT / "README.md" and check_inline_paths:
        issues.extend(_check_front_page(document, text))

    for match in MARKDOWN_LINK_RE.finditer(text):
        reference: str = match.group(1)
        target: Path | None = _resolve_markdown_target(document=document, reference=reference)
        if target is not None and not target.exists():
            issues.append(DocumentationIssue(document=document, kind="link", reference=reference))
        elif "#" in reference and (target is not None or reference.startswith("#")):
            page = target or document
            fragment = unquote(reference.partition("#")[2])
            if page.suffix == ".md" and fragment and fragment not in _anchors(page):
                issues.append(DocumentationIssue(document, "heading", reference))

    if check_inline_paths:
        prose: str = FENCED_CODE_RE.sub(repl="", string=text)
        prose = MARKDOWN_LINK_RE.sub(repl="", string=prose)
        for match in INLINE_CODE_RE.finditer(prose):
            reference = match.group(1)
            target = _inline_path_target(document=document, reference=reference)
            if target is not None and not target.exists():
                issues.append(DocumentationIssue(document=document, kind="path", reference=reference))

    return issues


def check_documentation_index() -> list[DocumentationIssue]:
    """Return tracked Markdown files that are not linked from the documentation index."""
    if not DOCUMENTATION_INDEX.is_file():
        return [
            DocumentationIssue(
                document=DOCUMENTATION_INDEX,
                kind="document",
                reference="central documentation index does not exist",
            )
        ]

    try:
        result: subprocess.CompletedProcess[str] = subprocess.run(
            args=["git", "ls-files", "--", "*.md"],  # noqa: S607 - repository Git is resolved from PATH
            cwd=REPO_ROOT,
            check=True,
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
    except (OSError, subprocess.CalledProcessError) as error:
        return [
            DocumentationIssue(
                document=DOCUMENTATION_INDEX,
                kind="index",
                reference=f"could not list tracked Markdown files: {error}",
            )
        ]

    tracked_documents: set[Path] = {
        (REPO_ROOT / line.strip()).resolve(strict=False) for line in result.stdout.splitlines() if line.strip()
    }
    tracked_documents.discard(DOCUMENTATION_INDEX.resolve(strict=False))

    index_text: str = DOCUMENTATION_INDEX.read_text(encoding="utf-8")
    indexed_documents: set[Path] = set()
    for match in MARKDOWN_LINK_RE.finditer(index_text):
        target: Path | None = _resolve_markdown_target(document=DOCUMENTATION_INDEX, reference=match.group(1))
        if target is not None and target.suffix.lower() == ".md":
            indexed_documents.add(target)

    return [
        DocumentationIssue(
            document=DOCUMENTATION_INDEX,
            kind="index entry",
            reference=_display_path(document),
        )
        for document in sorted(tracked_documents - indexed_documents)
    ]


def parse_arguments() -> argparse.Namespace:
    """Parse optional repository-relative documentation paths."""
    parser = argparse.ArgumentParser(
        description="Check documentation links, inline file references and default-run index coverage."
    )
    parser.add_argument(
        "documents",
        nargs="*",
        type=Path,
        help="Repository-relative Markdown files; defaults to the seven main READMEs plus central-index coverage.",
    )
    parser.add_argument(
        "--links-only",
        action="store_true",
        help="Check Markdown links but skip heuristic validation of inline-code file references.",
    )
    parser.add_argument("--specialist", type=Path, help="Check one specialist checkout instead of the consumer.")
    return parser.parse_args()


def main() -> int:
    """Run documentation checks and return a process exit code."""
    args: argparse.Namespace = parse_arguments()
    if args.specialist is not None:
        for_specialist = check_specialist(args.specialist.absolute())
        for issue in for_specialist:
            print(f"{issue.document}: unresolved {issue.kind}: {issue.reference}")
        return int(bool(for_specialist))
    using_default_documents = not args.documents
    requested: list[Path] = args.documents or list(DEFAULT_DOCUMENTS)
    documents: list[Path] = [path if path.is_absolute() else REPO_ROOT / path for path in requested]

    issues: list[DocumentationIssue] = []
    for document in documents:
        if not document.is_file():
            issues.append(DocumentationIssue(document=document, kind="document", reference="file does not exist"))
            continue
        issues.extend(check_document(document=document, check_inline_paths=not args.links_only))

    if using_default_documents:
        issues.extend(check_documentation_index())
        issues.extend(
            DocumentationIssue(document=DEFAULT_REGISTER, kind="work record", reference=detail)
            for detail in check_register(DEFAULT_REGISTER)
        )

    if issues:
        for issue in issues:
            print(f"{_display_path(issue.document)}: unresolved {issue.kind}: {issue.reference}")
        return 1

    coverage: str = " and central-index coverage" if using_default_documents else ""
    print(f"Documentation check passed for {len(documents)} file(s){coverage}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
