"""Capture effective culvert scenario inputs and exact output file fingerprints."""

import hashlib
import json
import platform
from pathlib import Path
from tempfile import NamedTemporaryFile

from ...classes.culvert.project import CulvertProject
from ..versioning import get_tools_version
from .config import project_record

SCENARIO_OUTPUTS = ("scenario_results.json", "scenario_results.csv", "scenario_results.md")


def write_scenario_manifest(project: CulvertProject, output_directory: Path) -> Path:
    """Publish a completion manifest only after the three scenario outputs exist.

    The embedded effective configuration is the exact parsed and materialized
    project used for the run, including resolved event scenarios and all explicit
    parameter settings. Its hash is not a hash of the original JSON/TOML/CSV bytes.
    Output digests bind the manifest to the existing reports.
    """
    config = project_record(project)
    canonical = json.dumps(config, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    outputs = {name: hashlib.sha256((output_directory / name).read_bytes()).hexdigest() for name in SCENARIO_OUTPUTS}
    manifest: dict[str, object] = {
        "manifest_version": 1,
        "status": "outputs_written",
        "software": {
            "python": platform.python_version(),
            "ryan-tools": get_tools_version(),
            "ryan-culverts": get_tools_version("ryan-culverts"),
        },
        "effective_project": config,
        "effective_project_sha256": hashlib.sha256(canonical).hexdigest(),
        "output_sha256": outputs,
    }
    destination = output_directory / "scenario_manifest.json"
    # The existing scenario workflow replaces its own output filenames. Publish
    # the corresponding manifest last and atomically, never advertise completion early.
    temp: Path | None = None
    try:
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=output_directory, delete=False) as stream:
            temp = Path(stream.name)
            stream.write(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n")
        temp.replace(destination)
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)
    return destination
