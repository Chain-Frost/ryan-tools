"""Capture effective culvert scenario inputs and exact output file fingerprints."""

import hashlib
import json
import platform
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import cast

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


def project_digest(config: dict[str, object]) -> str:
    """Hash the same canonical effective inputs during publication and review."""
    canonical = json.dumps(config, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def verified_scenario_manifest(source: Path, payload: bytes) -> tuple[dict[str, object], str] | None:
    """Check a complete scenario run before rendering, allowing legacy standalone JSON.

    Reject symlinks, missing outputs, changed project data and stale siblings.
    Expected filenames come from the workflow, never from untrusted JSON.
    Checksums establish internal consistency only.
    """
    path = source.with_name("scenario_manifest.json")
    if path.is_symlink():
        msg = "Scenario manifest cannot be a symlink."
        raise ValueError(msg)
    if not path.exists():
        return None
    raw = path.read_bytes()
    manifest = _object(json.loads(raw))
    outputs = _object(manifest.get("output_sha256"))
    if source.name != "scenario_results.json" or outputs.get(source.name) != hashlib.sha256(payload).hexdigest():
        msg = "Saved scenario results do not match the run manifest."
        raise ValueError(msg)
    if (
        manifest.get("manifest_version") != 1
        or manifest.get("workflow") != "scenario"
        or manifest.get("status") != "outputs_written"
        or set(outputs) != set(SCENARIO_OUTPUTS)
    ):
        msg = "Invalid or incomplete scenario output manifest."
        raise ValueError(msg)
    config = _object(manifest.get("effective_project"))
    if project_digest(config) != manifest.get("effective_project_sha256"):
        msg = "Effective project does not match the run manifest."
        raise ValueError(msg)
    for name in SCENARIO_OUTPUTS:
        target = source.with_name(name)
        if (
            target.is_symlink()
            or not target.is_file()
            or hashlib.sha256(target.read_bytes()).hexdigest() != outputs[name]
        ):
            msg = f"Missing or changed scenario output: {name}"
            raise ValueError(msg)
    return manifest, hashlib.sha256(raw).hexdigest()


def _object(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        msg = "Invalid object in scenario manifest."
        raise ValueError(msg)
    return cast("dict[str, object]", value)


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
        "effective_project_sha256": project_digest(config),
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
