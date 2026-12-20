"""Capture effective culvert scenario inputs and exact output file fingerprints."""

import hashlib
import json
import os
import platform
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from typing import cast

from ...classes.culvert.project import CulvertProject
from ..versioning import get_tools_version
from .config import project_record

SCENARIO_OUTPUTS = ("scenario_results.json", "scenario_results.csv", "scenario_results.md")
WORKFLOW_OUTPUTS = {
    "scenario": SCENARIO_OUTPUTS,
    "design": ("design_results.json", "design_results.md"),
    "rating": ("rating_curve.json", "rating_curve.csv"),
    "uncertainty": (
        "uncertainty_results.json",
        "uncertainty_results.csv",
        "uncertainty_summary.csv",
        "uncertainty_results.md",
    ),
}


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
    """Check a complete scenario run before rendering, allowing legacy standalone JSON."""
    return verified_run_manifest(source, payload, "scenario", allow_legacy=True)


def verified_run_manifest(
    source: Path, payload: bytes, workflow: str, *, allow_legacy: bool = False
) -> tuple[dict[str, object], str] | None:
    """Verify every expected output and effective input record before report generation."""
    if workflow not in WORKFLOW_OUTPUTS or (allow_legacy and workflow != "scenario"):
        msg = "Unsupported audit workflow."
        raise ValueError(msg)
    expected = WORKFLOW_OUTPUTS[workflow]
    path = _manifest_path(source, workflow, allow_legacy)
    if path is None:
        return None
    raw = path.read_bytes()
    manifest = _object(json.loads(raw))
    outputs = _object(manifest.get("output_sha256"))
    if source.name != expected[0] or outputs.get(source.name) != hashlib.sha256(payload).hexdigest():
        msg = f"Saved {workflow} results do not match the run manifest."
        raise ValueError(msg)
    if (
        manifest.get("manifest_version") != 1
        or manifest.get("workflow") != workflow
        or manifest.get("status") != "outputs_written"
        or set(outputs) != set(expected)
    ):
        msg = f"Invalid or incomplete {workflow} output manifest."
        raise ValueError(msg)
    config = _object(manifest.get("effective_project"))
    if project_digest(config) != manifest.get("effective_project_sha256"):
        msg = "Effective project does not match the run manifest."
        raise ValueError(msg)
    for name in expected:
        target = source.with_name(name)
        if (
            target.is_symlink()
            or not target.is_file()
            or hashlib.sha256(target.read_bytes()).hexdigest() != outputs[name]
        ):
            msg = f"Missing or changed {workflow} output: {name}"
            raise ValueError(msg)
    return manifest, hashlib.sha256(raw).hexdigest()


def _manifest_path(source: Path, workflow: str, allow_legacy: bool) -> Path | None:
    pending = source.with_name(f".{workflow}_publication_pending")
    if pending.exists() or pending.is_symlink():
        msg = f"Interrupted or active {workflow} publication; review and move the incomplete output set."
        raise ValueError(msg)
    path = source.with_name(f"{workflow}_manifest.json")
    if path.is_symlink() or source.is_symlink():
        msg = f"{workflow.capitalize()} manifest and source cannot be symlinks."
        raise ValueError(msg)
    if not path.exists():
        if allow_legacy:
            return None
        msg = f"Missing {workflow} run manifest."
        raise ValueError(msg)
    return path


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


def _check_new_outputs(directory: Path, names: Sequence[str]) -> None:
    existing = [name for name in names if (directory / name).exists() or (directory / name).is_symlink()]
    if existing:
        msg = f"Run output already exists: {', '.join(existing)}. Choose a new output directory or move the old set."
        raise FileExistsError(msg)


def _publish_run(staged: Path, directory: Path, workflow: str) -> None:
    expected = WORKFLOW_OUTPUTS[workflow]
    names = (*expected, f"{workflow}_manifest.json")
    source = staged / expected[0]
    verified_run_manifest(source, source.read_bytes(), workflow)
    _check_new_outputs(directory, (*names, f"{workflow}_audit.xlsx"))
    pending = directory / f".{workflow}_publication_pending"
    # Distinguish an interrupted first publication from legacy standalone JSON
    # and prevent competing writers for this workflow.
    with pending.open("x", encoding="utf-8") as stream:
        stream.write("Publication incomplete until this marker is removed. Do not edit or reuse this run.\n")
    attempted: list[str] = []
    try:
        # Files are staged on the destination filesystem; publish manifest last.
        for name in names:
            # Track the in-flight destination before link creation: an interruption
            # after the syscall succeeds must not leave a legacy-looking partial run.
            attempted.append(name)
            os.link(staged / name, directory / name)
    except BaseException as exc:
        # Roll back only our own hard links. Retain the pending marker if cleanup fails.
        for name in reversed(attempted):
            target = directory / name
            if target.exists() or target.is_symlink():
                if target.is_symlink() or not target.samefile(staged / name):
                    msg = f"Published output was replaced during recovery: {target}"
                    raise RuntimeError(msg) from exc
                target.unlink()
        pending.unlink()
        raise
    pending.unlink()


@contextmanager
def staged_run(directory: Path, workflow: str) -> Generator[Path, None, None]:
    """Stage and seal a run without overwriting existing results or audit workbooks."""
    if workflow not in WORKFLOW_OUTPUTS:
        msg = "Unsupported run workflow."
        raise ValueError(msg)
    names = (
        *WORKFLOW_OUTPUTS[workflow],
        f"{workflow}_manifest.json",
        f"{workflow}_audit.xlsx",
        f".{workflow}_publication_pending",
    )
    _check_new_outputs(directory, names)
    directory.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=f".{workflow}-stage-", dir=directory) as temporary:
        staged = Path(temporary)
        yield staged
        _publish_run(staged, directory, workflow)
