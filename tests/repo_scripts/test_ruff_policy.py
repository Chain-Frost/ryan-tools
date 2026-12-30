"""Check configuration drift without requiring Ruff in the pytest environment."""

import tomllib
from pathlib import Path

ROOT = Path(__file__).absolute().parents[2]


def test_ruff_exemptions_reference_existing_files() -> None:
    """Removing a source file must also retire its literal rule exceptions."""
    with (ROOT / "ruff.toml").open("rb") as stream:
        exemptions: dict[str, list[str]] = tomllib.load(stream)["lint"]["per-file-ignores"]
    literals = [path for path in exemptions if not any(token in path for token in "!*?[{")]
    assert not [path for path in literals if not (ROOT / path).is_file()]
