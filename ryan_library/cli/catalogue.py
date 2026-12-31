"""Discover Ryan Tools workflows without running scripts or opening project inputs."""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import subprocess
from typing import Any

from ..api_index import describe_api, search_api
from ..capabilities import describe_capability, get_example, list_packages, search_capabilities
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
        for match in result.get("capabilities", {}).get("matches", []):
            print(f"{match['id']}  [{match['package']}]  {match['title']}")
        for item in result["workflows"]:
            suffix = "" if item["available"] else " [unavailable]"
            print(f"{item['id']}  [{item['domain']}]  {item['title']}{suffix}")
        if not result["workflow_count"] and not result.get("capabilities", {}).get("matches"):
            print("No matching workflows.")


def _python_guide(topic: str) -> int:
    details = describe_capability(topic)
    if "error" in details:
        matches = search_capabilities(topic, limit=25)
        print(json.dumps(matches, indent=2))
        return 0 if matches.get("total") else 1
    recipe = get_example(topic)
    print(f"{details['title']} ({details['package']} {details['version']})")
    if details["scope"] == "recipe":
        print("Inputs and results describe the whole recipe. Follow the example below.")
    else:
        print(f"from {details['module']} import {details['function']}")
    print("Inputs", json.dumps(details["inputs"], indent=2))
    print("Result", json.dumps(details["result"], indent=2))
    print("Requires", details["requires"], "Native", details["native"])
    if details["missing_packages"]:
        print("Missing packages", details["missing_packages"])
    if details["version_warnings"]:
        print("Version warnings", details["version_warnings"])
    print(details["limits"])
    if "qualification_warning" in details:
        print(details["qualification_warning"])
    print("Published evidence", json.dumps(details["qualification"], indent=2))
    if "fixtures" in recipe:
        print("Save the listed CSV files beside the example in a fresh folder.")
        print(json.dumps(recipe["fixtures"], indent=2))
    print(recipe["example"])
    print("Expected", recipe["expected"])
    return 0


def main(argv: list[str] | None = None) -> int:
    """Search the same profile-aware catalogue used by MCP."""
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    health = actions.add_parser("health", help="Report interpreter, active profile, script source and workflow counts.")
    health.add_argument("--json", action="store_true", help="Emit JSON (default).")
    api = actions.add_parser("api", help="Inspect installed Python exports without importing providers.")
    commands = api.add_subparsers(dest="operation", required=True)
    search = commands.add_parser("search", help="Search indexed names and documentation.")
    search.add_argument("terms", nargs="+")
    search.add_argument("--limit", type=int, default=10)
    search.add_argument("--offset", type=int, default=0)
    describe = commands.add_parser("describe", help="Read one fully qualified export.")
    describe.add_argument("name")
    for command_parser in (search, describe):
        command_parser.add_argument("--json", action="store_true", help="Emit JSON (default).")
    guide = actions.add_parser("guide", help="Read packaged guidance offline.")
    guide.add_argument("topic", help="start, engineering, search term or capability ID", default="start", nargs="?")
    packages = actions.add_parser("packages", help="Inspect installed specialist catalogue versions.")
    packages.add_argument("--json", action="store_true")
    capabilities = actions.add_parser("capabilities", help="Find Python calculations in installed wheels.")
    capabilities.add_argument("--offset", type=int, default=0, help="Continue from next_offset.")
    capabilities.add_argument("terms", nargs="*")
    capabilities.add_argument("--json", action="store_true")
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
    return _dispatch(parser.parse_args(argv), parser)


def _dispatch(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    if args.action == "health":
        # Keep the SDK and processor imports off the lightweight catalogue path.
        from ..mcp.server import check_repo_health

        print(json.dumps(check_repo_health(), indent=2))
        return 0
    if args.action == "api":
        response = (
            describe_api(args.name)
            if args.operation == "describe"
            else search_api(" ".join(args.terms), limit=args.limit, offset=args.offset)
        )
        print(json.dumps(response, indent=2))
        return int("error" in response)
    if args.action == "guide":
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_ .-]*", args.topic):
            parser.error("Expected a guide topic or capability ID.")
        if args.topic not in {"engineering", "start"}:
            return _python_guide(args.topic)
        print(engineering_guide() if args.topic == "engineering" else start_guide(), end="")
        return 0
    if args.action in {"packages", "capabilities"}:
        data = (
            list_packages()
            if args.action == "packages"
            else search_capabilities(" ".join(args.terms), limit=25, offset=args.offset)
        )
        print(json.dumps(data, indent=2))
        return int("error" in data)
    if args.action == "describe" and re.fullmatch(r"[a-z]\w*(?:\.\w+)+", args.workflow_id):
        if not args.json:
            return _python_guide(args.workflow_id)
        details = describe_capability(args.workflow_id)
        print(json.dumps(details, indent=2))
        return int("error" in details)
    return _workflow(args, parser)


def _workflow(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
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
            if args.action == "search" and not args.domain:
                result["capabilities"] = search_capabilities(" ".join(args.terms))
            result["next_step"] = "ryan-tools describe WORKFLOW_ID"
    except WorkflowRegistryError as exc:
        parser.error(str(exc))
    _display(result, as_json=args.json, describe=args.action == "describe")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
