"""Check documentation diagnostics using a temporary repository layout."""

import sys
from importlib import import_module
from pathlib import Path

import pytest


@pytest.mark.parametrize(
    ("target", "error"),
    [
        ("#example", False),
        ("guide.md#example", False),
        ("guide.md#example-1", False),
        ("guide.md#explicit", False),
        ("guide.md#example-2", True),
        ("guide.md#inside-code", True),
        ("https://example.org/#remote", False),
    ],
)
def test_heading_links(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, target: str, error: bool) -> None:
    monkeypatch.setattr(sys, "path", [str(Path(__file__).absolute().parents[2] / "repo-scripts"), *sys.path])
    check = import_module("check_documentation")
    page = tmp_path / "README.md"
    page.write_text(f"# Example\n[link]({target})", encoding="utf-8")
    (tmp_path / "guide.md").write_text(
        '# Example!\n## Example\n<a id="explicit"></a>\n```python\n# Inside code\n```', encoding="utf-8"
    )
    issues = check.check_document(page)
    assert [issue.kind for issue in issues] == (["heading"] if error else [])


def test_front_page_contracts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "path", [str(Path(__file__).absolute().parents[2] / "repo-scripts"), *sys.path])
    check = import_module("check_documentation")
    monkeypatch.setattr(check, "REPO_ROOT", tmp_path)
    (tmp_path / "pyproject.toml").write_text("[project.optional-dependencies]\nmcp = []", encoding="utf-8")
    page = tmp_path / "README.md"
    page.write_text(
        "ryan-tools[mcp,missing]\nhttps://pypi.org/project/ryan-core/1.2/\n```python\nmain_processing()\n```",
        encoding="utf-8",
    )
    assert [(issue.kind, issue.reference) for issue in check.check_document(page)] == [
        ("package extra", "missing"),
        ("versioned installation link", "https://pypi.org/project/ryan-core/1.2/"),
        ("legacy API", "main_processing"),
    ]


def test_specialist_contracts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "path", [str(Path(__file__).absolute().parents[2] / "repo-scripts"), *sys.path])
    check = import_module("check_documentation")
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname="ryan-demo"\n[project.optional-dependencies]\nanalysis=[]', encoding="utf-8"
    )
    page = tmp_path / "README.md"
    page.write_text("ryan-demo[analysis]\n## Validation and related projects", encoding="utf-8")
    assert not check.check_specialist(tmp_path)
    page.write_text("ryan-demo[missing]\n[Install](#invalid)", encoding="utf-8")
    assert {item.kind for item in check.check_specialist(tmp_path)} == {"package extra", "heading", "section"}
