"""Offline documentation shared by the catalogue CLI and MCP resources."""

from importlib.resources import files
from typing import Final

START_URI: Final = "ryan-tools://guidance/start"
ENGINEERING_URI: Final = "ryan-tools://guidance/engineering"


def start_guide() -> str:
    """Read the installed discovery guide without consulting the working directory."""
    return files("ryan_library.resources.mcp").joinpath("start.md").read_text(encoding="utf-8")


def engineering_guide() -> str:
    """Read the installed engineering examples and applicability notes."""
    return files("ryan_library.resources.mcp").joinpath("engineering.md").read_text(encoding="utf-8")
