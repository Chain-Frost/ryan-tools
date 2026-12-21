"""Screen historical regional method inputs offline."""

import argparse
from pathlib import Path

from .batch import screen_file
from .catalogue import METHODS


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalogue", action="store_true", help="list method identifiers and source locators")
    parser.add_argument("--input", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.catalogue:
        if args.input is not None or args.output is not None:
            parser.error("--catalogue is separate from --input/--output")
        for method in METHODS.values():
            print(f"{method.identifier}: {method.region}, {method.physical_class}; {method.source_locator}; BLOCKED")
        return
    if args.input is None or args.output is None:
        parser.error("--input and --output are required")
    try:
        screen_file(args.input, args.output)
    except (ValueError, OSError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
