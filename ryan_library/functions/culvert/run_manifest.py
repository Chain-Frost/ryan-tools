"""Capture effective culvert scenario inputs and exact output file fingerprints."""

import hashlib
import json
import platform
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile

from ...classes.culvert.project import CulvertProject
from ..versioning import get_tools_version
from .config import project_record

SCENARIO_OUTPUTS = ("scenario_results.json", "scenario_results.csv", "scenario_results.md")


@dataclass(frozen=True)
class InputArtifact:
    """Identity of an original input file as consumed, not re-read afterwards."""

    role: str
    path: str
    sha256: str
    byte_count: int


def capture_input(path: Path, role: str) -> tuple[bytes, InputArtifact]:
    """Read an input once and fingerprint the exact bytes returned for parsing."""
    raw = path.read_bytes()
    return raw, InputArtifact(role, str(path.absolute()), hashlib.sha256(raw).hexdigest(), len(raw))


def write_scenario_manifest(
    project: CulvertProject,
    output_directory: Path,
    *,
    input_artifacts: Sequence[InputArtifact] = (),
    execution: dict[str, object] | None = None,
) -> Path:
    """Publish the scenario manifest after all scenario outputs exist."""
    return write_run_manifest(
        project,
        output_directory,
        "scenario",
        SCENARIO_OUTPUTS,
        input_artifacts=input_artifacts,
        execution=execution,
    )


def write_run_manifest(
    project: CulvertProject,
    output_directory: Path,
    workflow: str,
    output_names: Sequence[str],
    *,
    input_artifacts: Sequence[InputArtifact] = (),
    execution: dict[str, object] | None = None,
) -> Path:
    """Bind original inputs, effective project, execution selections and outputs."""
    config = project_record(project)
    canonical = json.dumps(config, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    outputs = {name: hashlib.sha256((output_directory / name).read_bytes()).hexdigest() for name in output_names}
    manifest: dict[str, object] = {
        "manifest_version": 1,
        "status": "outputs_written",
        "workflow": workflow,
        "input_artifacts": [asdict(artifact) for artifact in input_artifacts],
        "execution": execution or {},
        "software": {
            "python": platform.python_version(),
            "ryan-tools": get_tools_version(),
            "ryan-culverts": get_tools_version("ryan-culverts"),
        },
        "effective_project": config,
        "effective_project_sha256": hashlib.sha256(canonical).hexdigest(),
        "output_sha256": outputs,
    }
    destination = output_directory / f"{workflow}_manifest.json"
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
