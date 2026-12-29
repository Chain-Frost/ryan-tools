"""Discover Ryan Tools workflows without running scripts or opening project inputs."""

from __future__ import annotations

import argparse
import json
import os
import shlex
import subprocess
from typing import Any

from ..mcp.guides import engineering_guide, start_guide
from ..mcp.registry import WorkflowRegistry, WorkflowRegistryError


def _command(arguments: list[str]) -> str:
    return subprocess.list2cmdline(arguments) if os.name == "nt" else shlex.join(arguments)


def _display(result: dict[str, Any], *, as_json: bool, describe: bool) -> None:
    if as_json:
        print(json.dumps(result, indent=2))
    elif describe:
        print(result["title"])
        print(result["purpose"])
        print(f"Effect: {result['mutation']}")
        if result.get("help_command"):
            print("Help:", _command(result["help_command"]))
        else:
            print(result.get("error", "Automatic help invocation is disabled for this workflow."))
        if result.get("external_prerequisites"):
            print("Prerequisites:", json.dumps(result["external_prerequisites"], indent=2))
        for scenario in result.get("resolved_scenarios", []):
            print(scenario["name"], _command(scenario["command"]))
            if scenario.get("note"):
                print(scenario["note"])
    else:
        for item in result["workflows"]:
            suffix = "" if item["available"] else " [unavailable]"
            print(f"{item['id']}  [{item['domain']}]  {item['title']}{suffix}")
        if not result["workflow_count"]:
            print("No matching workflows.")


def main(argv: list[str] | None = None) -> int:
    """Search the same profile-aware catalogue used by MCP."""
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    guide = actions.add_parser("guide", help="Read packaged guidance offline.")
    guide.add_argument("topic", choices=("start", "engineering"), default="start", nargs="?")
    for action, help_text in (
        ("list", "List workflow IDs and titles."),
        ("search", "Match all words against IDs, titles, descriptions and keywords."),
        ("describe", "Show usage, prerequisites and examples for one workflow ID."),
    ):
        command = actions.add_parser(action, help=help_text)
        command.add_argument("--json", action="store_true", help="Emit structured catalogue metadata.")
        if action == "describe":
            command.add_argument("workflow_id")
        else:
            command.add_argument("--domain", help="Limit results to one domain.")
            if action == "search":
                command.add_argument("terms", nargs="+")
    args = parser.parse_args(argv)
    if args.action == "guide":
        print(engineering_guide() if args.topic == "engineering" else start_guide(), end="")
        return 0
    try:
        registry = WorkflowRegistry()
        if args.action == "describe":
            result = registry.get_workflow(args.workflow_id)
            if "id" not in result:
                parser.error(result["error"])
        else:
            result = registry.list_workflows(
                domain=args.domain, query=" ".join(getattr(args, "terms", [])), include_unavailable=True
            )
            result["next_step"] = "ryan-tools describe WORKFLOW_ID"
    except WorkflowRegistryError as exc:
        parser.error(str(exc))
    _display(result, as_json=args.json, describe=args.action == "describe")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
