"""Build the Pages site from packaged guides, public callables and CLI help."""

from __future__ import annotations

import argparse
import inspect
from contextlib import redirect_stdout
from html import escape
from importlib import import_module
from importlib.metadata import version
from io import StringIO
from pathlib import Path

from ryan_core.functions.engineering_units import convert_value
from ryan_hydrology.functions.hydrology.event_frequency import aep_from_one_in_x, aep_percent_to_fraction
from ryan_hydrology.functions.hydrology.ffa_exchange import read_ffa_comparison

from ryan_library.cli import catalogue, tuflow_runner
from ryan_library.mcp import installed_scripts
from ryan_library.mcp.guides import engineering_guide, start_guide
from ryan_library.mcp.registry import WorkflowRegistry

STYLE = """
body{font:17px/1.6 system-ui,sans-serif;color:#163443;max-width:58rem;margin:auto;padding:1rem 5% 4rem}
nav{display:flex;gap:1.4rem;flex-wrap:wrap;border-bottom:2px solid #0c766c;padding:1rem 0}
a{color:#00645f;text-underline-offset:.2em}h1,h2{line-height:1.2;margin-top:1.5em}
pre{white-space:pre-wrap;background:#edf5f5;padding:1rem;border-left:3px solid #0c766c}
code,pre{font-size:.93em;overflow-wrap:anywhere}footer{margin-top:3rem;border-top:1px solid #a5baba;padding-top:1rem}
"""


def api_reference() -> str:
    """Render only the reviewed workflow discovery and exchange entry points."""
    sections = ["# Python API", "Selected discovery, unit conversion and flood-frequency interfaces."]
    for function in (
        WorkflowRegistry.list_workflows,
        WorkflowRegistry.get_workflow,
        convert_value,
        aep_from_one_in_x,
        aep_percent_to_fraction,
        read_ffa_comparison,
    ):
        name = function.__qualname__
        signature = inspect.signature(function)
        detail = inspect.getdoc(function) or "See the package guide for applicable inputs."
        sections.append(f"## {name}\n\n```python\n{function.__module__}.{name}{signature}\n```\n\n{escape(detail)}")
    return "\n\n".join(sections)


def cli_reference() -> str:
    """Ask the supported parsers for help without reading inputs or running a model."""
    sections = ["# Command line"]
    for command, parse in (
        ("ryan-tools", catalogue.main),
        ("ryan-tools guide", catalogue.main),
        ("ryan-tools list", catalogue.main),
        ("ryan-tools search", catalogue.main),
        ("ryan-tools describe", catalogue.main),
        ("ryan-scripts", installed_scripts.main),
        ("ryan-scripts copy", installed_scripts.main),
        ("tuflow-runner", tuflow_runner.parse_arguments),
    ):
        output = StringIO()
        with redirect_stdout(output):
            try:
                parse([*command.split()[1:], "--help"])
            except SystemExit as error:
                if error.code != 0:
                    raise
        help_text = output.getvalue().replace(Path(__file__).name, command.split()[0])
        if "usage:" not in help_text:
            msg = f"Missing CLI help for {command}"
            raise ValueError(msg)
        sections.append(f"## {command}\n\n```text\n{help_text.rstrip()}\n```")
    return "\n\n".join(sections)


def build(destination: Path, revision: str) -> None:
    """Write a self-contained, relative-link site into a new directory."""
    render = import_module("markdown").markdown
    pages = {
        "index": ("Workflows", engineering_guide()),
        "agents": ("Agent guide", start_guide()),
        "api": ("Python API", api_reference()),
        "cli": ("Command line", cli_reference()),
    }
    navigation = "".join(f'<a href="{key}.html">{title}</a>' for key, (title, _) in pages.items())
    packages = ", ".join(f"{name} {version(name)}" for name in ("ryan-core", "ryan-hydrology", "ryan-tuflow"))
    destination.mkdir(parents=True, exist_ok=False)
    for key, (title, source) in pages.items():
        body = render(source, extensions=["fenced_code", "tables", "toc"])
        html = f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title} · Ryan Tools</title><style>{STYLE}</style></head>
<body><nav>{navigation}</nav><main>{body}</main><footer>Ryan Tools · {escape(revision)} · {escape(packages)}
<br><a href="https://github.com/Chain-Frost/ryan-tools/tree/main/docs">All guides and validation records</a>
</footer></body></html>"""
        (destination / f"{key}.html").write_text(html, encoding="utf-8")
    (destination / ".nojekyll").touch()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--revision", default="local checkout")
    options = parser.parse_args()
    build(options.directory, options.revision)
