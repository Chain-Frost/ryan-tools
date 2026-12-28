"""Ryan Tools application defaults for the legacy function namespace."""

import json
from pathlib import Path
from typing import cast

from loguru import logger
from ryan_core.functions.path_stuff import network_drive_mapping


def _configure_drive_defaults() -> None:
    """Keep site-specific configuration in the application, preserving existing overrides."""
    config = Path(__file__).absolute().parents[1] / "classes" / "path_mappings.json"
    try:
        settings: object = json.loads(config.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return
    except (OSError, ValueError) as exc:
        logger.warning("Failed to load path_mappings.json: {}", exc)
        return
    if isinstance(settings, dict):
        for prefix, drive in cast(dict[object, object], settings).items():
            if isinstance(prefix, str) and isinstance(drive, str):
                network_drive_mapping.setdefault(prefix, drive)


_configure_drive_defaults()
