"""Inspect one trusted, installed Hydrology Datapack profile offline.

Supply the path to project.json or preburst.json from a verified extraction.
Use the separate PMP Toolkit CLI for installation. This example reads the
selected profiles without downloading resources or inferring site coverage.
"""

import argparse
from importlib import import_module
from pathlib import Path


def main() -> int:
    """Print verified profile identities, resource references and coverage as JSON."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("--allow-synthetic", action="store_true", help="For synthetic test profiles only.")
    args = parser.parse_args()
    cli = import_module("pmp_toolkit.cli")
    command = ["data", "status", "--config", str(args.config)]
    if args.allow_synthetic:
        command.append("--allow-synthetic")
    return int(cli.main(command))


if __name__ == "__main__":
    raise SystemExit(main())
